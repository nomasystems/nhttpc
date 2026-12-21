-module(nhttpc_stream_send).

-moduledoc """
Request streaming (upload) for nhttpc client.

Extracted from nhttpc.erl to improve module cohesion.
This module handles:
- Streaming POST/PUT requests with large bodies
- File upload streaming
- HTTP/1.1 chunked upload
- HTTP/2 DATA frame upload streaming through the codec send queue
- The source of a oneshot HTTP/3 upload. `nhttpc_request` sends its chunks

On HTTP/2 the body goes through the send queue of `nhttp_h2`. A chunk
that outruns the peer's credit waits in the codec, bounded by
`nhttpc_h2:max_send_buffer/0`, and the uploader reads the socket while
it waits, so that the WINDOW_UPDATE frames that free the queue are
seen. Progress reports the octets written to the socket.

A response that ends before the body does not stop it. The body goes on
to its end, then a PING round trip shows that the peer read it, and the
response returns. RST_STREAM from the peer, a lost connection or the
request deadline ends the body first, and the response stands. It stands
after a failure of the source too, and that failure goes to the log.
""".

-include("nhttpc.hrl").

-export([
    do_streaming_upload/5,
    h2_deadline/1,
    h3_upload/2,
    next_h3_chunk/1,
    prepare_stream_source/2,
    send_h2_body/6
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([
    body/0,
    h3_source/0,

    on_upload_progress_callback/0,
    stream_body_opts/0,
    stream_chunk/0,
    stream_iterator/0,
    stream_source/0
]).

-type body() ::
    iodata()
    | {stream, stream_source()}
    | {stream, stream_source(), stream_body_opts()}.

-type stream_source() ::
    {file, file:filename()}
    | stream_iterator().

-type stream_iterator() ::
    fun(() -> stream_chunk()).

-type stream_chunk() ::
    {ok, iodata(), stream_iterator()}
    | fin
    | {error, nhttpc_error:any_reason()}.

-doc """
Options of a streaming body. `size` is the body length for the
`content-length` header. `chunk_size` is the read size of a file
source, 65536 octets by default. It is not a frame size: the HTTP/2
codec splits every chunk at the peer's SETTINGS_MAX_FRAME_SIZE and
holds what the send windows cannot take yet.
""".
-type stream_body_opts() :: #{
    size => pos_integer(),
    chunk_size => pos_integer()
}.

-type on_upload_progress_callback() ::
    fun((Sent :: non_neg_integer(), Total :: non_neg_integer() | unknown) -> ok).

-type h2_upload_state() :: sending | answered | confirming | done.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(DEFAULT_CHUNK_SIZE, 65536).
-define(H2_CANCEL_WAIT_MS, 5000).

%%%-----------------------------------------------------------------------------
%% RECORDS
%%%-----------------------------------------------------------------------------
-record(h2_upload, {
    socket :: nhttp_sock:t(),
    h2_conn :: nhttp_h2:conn(),
    stream_id :: nhttp_lib:stream_id(),
    timeout :: timeout(),
    slice :: pos_integer(),
    progress_cb :: on_upload_progress_callback() | undefined,
    sent = 0 :: non_neg_integer(),
    total :: non_neg_integer() | unknown,
    deadline :: integer() | infinity,
    events = [] :: [nhttp_h2:event()],
    state = sending :: h2_upload_state(),
    ping = undefined :: binary() | undefined
}).

-record(h3_source, {
    iterator :: stream_iterator(),
    progress_cb :: on_upload_progress_callback() | undefined,
    total :: non_neg_integer() | unknown,
    sent = 0 :: non_neg_integer(),
    chunk = none :: none | non_neg_integer()
}).

-doc "The source of a oneshot HTTP/3 upload, with the progress to report.".
-opaque h3_source() :: #h3_source{}.

%%%-----------------------------------------------------------------------------
%% INTERNAL: STREAMING UPLOAD EXECUTION
%%%-----------------------------------------------------------------------------
-doc "Execute a streaming upload request.".
-spec do_streaming_upload(
    nhttp_sock:t(), http1_1 | http2, nhttp_lib:request(), nhttpc:opts(), timeout()
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
do_streaming_upload(Socket, Protocol, #{body := StreamBody} = Req, Opts, Timeout) ->
    case get_stream_source(StreamBody) of
        {ok, Source, StreamOpts} ->
            case prepare_stream_source(Source, StreamOpts) of
                {ok, Iterator, Size} ->
                    case Protocol of
                        http1_1 ->
                            do_h1_streaming_upload(Socket, Req, Iterator, Size, Opts, Timeout);
                        http2 ->
                            do_h2_streaming_upload(Socket, Req, Iterator, Size, Opts, Timeout)
                    end;
                {error, _} = Error ->
                    Error
            end;
        {error, not_streaming} ->
            nhttp_error:upload_error(invalid_stream_body)
    end.

-spec file_iterator(file:filename(), pos_integer()) ->
    {ok, stream_iterator()} | {error, nhttpc_error:any_reason()}.
file_iterator(FilePath, ChunkSize) ->
    case file:open(FilePath, [read, binary, raw]) of
        {ok, Fd} ->
            {ok, make_file_iterator(Fd, ChunkSize)};
        {error, Reason} ->
            nhttp_error:file_error(open, FilePath, Reason)
    end.

-doc "Get streaming source and options from body.".
-spec get_stream_source(body()) ->
    {ok, stream_source(), stream_body_opts()} | {error, not_streaming}.
get_stream_source({stream, Source}) ->
    {ok, Source, #{}};
get_stream_source({stream, Source, Opts}) ->
    {ok, Source, Opts};
get_stream_source(_) ->
    {error, not_streaming}.

-spec make_file_iterator(file:io_device(), pos_integer()) -> stream_iterator().
make_file_iterator(Fd, ChunkSize) ->
    fun() ->
        case file:read(Fd, ChunkSize) of
            {ok, Data} ->
                {ok, Data, make_file_iterator(Fd, ChunkSize)};
            eof ->
                file:close(Fd),
                fin;
            {error, Reason} ->
                file:close(Fd),
                nhttp_error:file_error(read, Reason)
        end
    end.

-doc """
The iterator of a stream source and the size of the body when it is
known. A file source is opened by the caller, and the caller is the one
process that can read it.
""".
-spec prepare_stream_source(stream_source(), stream_body_opts()) ->
    {ok, stream_iterator(), non_neg_integer() | unknown} | {error, nhttpc_error:any_reason()}.
prepare_stream_source({file, FilePath}, Opts) ->
    ChunkSize = maps:get(chunk_size, Opts, ?DEFAULT_CHUNK_SIZE),
    case maps:get(size, Opts, undefined) of
        undefined ->
            case file:read_file_info(FilePath) of
                {ok, FileInfo} ->
                    Size = element(2, FileInfo),
                    case file_iterator(FilePath, ChunkSize) of
                        {ok, Iterator} -> {ok, Iterator, Size};
                        {error, _} = Error -> Error
                    end;
                {error, Reason} ->
                    nhttp_error:file_error(read_file_info, Reason)
            end;
        Size when is_integer(Size) ->
            case file_iterator(FilePath, ChunkSize) of
                {ok, Iterator} -> {ok, Iterator, Size};
                {error, _} = Error -> Error
            end
    end;
prepare_stream_source(Iterator, Opts) when is_function(Iterator, 0) ->
    Size = maps:get(size, Opts, unknown),
    {ok, Iterator, Size}.

%%%-----------------------------------------------------------------------------
%% INTERNAL: HTTP/1.1 STREAMING UPLOAD
%%%-----------------------------------------------------------------------------
-doc """
Execute HTTP/1.1 streaming upload.
Uses Content-Length if size is known, otherwise uses chunked transfer encoding.
""".
-spec do_h1_streaming_upload(
    nhttp_sock:t(),
    nhttp_lib:request(),
    stream_iterator(),
    non_neg_integer() | unknown,
    nhttpc:opts(),
    timeout()
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
do_h1_streaming_upload(Socket, Req, Iterator, Size, Opts, Timeout) ->
    #{method := Method, path := Path, headers := Headers} = Req,
    {FinalHeaders, UseChunked} =
        case Size of
            unknown ->
                ChunkedHeaders = add_header_if_missing(
                    <<"transfer-encoding">>, <<"chunked">>, Headers
                ),
                {ChunkedHeaders, true};
            N when is_integer(N) ->
                CLHeaders = add_header_if_missing(
                    <<"content-length">>, integer_to_binary(N), Headers
                ),
                {CLHeaders, false}
        end,
    RequestLine = [
        nhttp_lib:encode_method(Method),
        <<" ">>,
        Path,
        <<" HTTP/1.1\r\n">>,
        encode_headers_iolist(FinalHeaders),
        <<"\r\n">>
    ],
    case nhttp_sock:send(Socket, RequestLine) of
        ok ->
            ProgressCb = maps:get(on_upload_progress, Opts, undefined),
            case stream_h1_upload_body(Socket, Iterator, UseChunked, ProgressCb, 0, Size) of
                ok ->
                    recv_h1_response(
                        Socket, <<>>, Timeout, nhttpc_request:h1_parse_opts(Opts)
                    );
                {error, _} = Error ->
                    Error
            end;
        {error, Reason} ->
            nhttp_error:send_error(Reason)
    end.

-spec recv_h1_response(nhttp_sock:t(), binary(), timeout(), nhttp_h1:opts()) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
recv_h1_response(Socket, Buffer, Timeout, ParseOpts) ->
    case nhttp_sock:recv(Socket, 0, Timeout) of
        {ok, Data} ->
            Combined = <<Buffer/binary, Data/binary>>,
            case nhttp_h1:parse_response(Combined, ParseOpts) of
                {ok, Resp, _Consumed} ->
                    {ok, Resp};
                {more, _} ->
                    recv_h1_response(Socket, Combined, Timeout, ParseOpts);
                {error, Reason} ->
                    nhttp_error:malformed_response(Reason, <<>>)
            end;
        {error, timeout} ->
            nhttp_error:request_timeout(Timeout);
        {error, Reason} ->
            nhttp_error:recv_error(Reason)
    end.

-doc "Stream body chunks for HTTP/1.1.".
-spec stream_h1_upload_body(
    nhttp_sock:t(),
    stream_iterator(),
    boolean(),
    on_upload_progress_callback() | undefined,
    non_neg_integer(),
    non_neg_integer() | unknown
) ->
    ok | {error, nhttpc_error:any_reason()}.
stream_h1_upload_body(Socket, Iterator, UseChunked, ProgressCb, Sent, Total) ->
    case Iterator() of
        {ok, Chunk, NextIterator} ->
            ChunkData =
                case UseChunked of
                    true ->
                        ChunkSize = iolist_size(Chunk),
                        [integer_to_binary(ChunkSize, 16), <<"\r\n">>, Chunk, <<"\r\n">>];
                    false ->
                        Chunk
                end,
            case nhttp_sock:send(Socket, ChunkData) of
                ok ->
                    ChunkBytes = iolist_size(Chunk),
                    NewSent = Sent + ChunkBytes,
                    maybe_call_progress(ProgressCb, NewSent, Total),
                    stream_h1_upload_body(
                        Socket, NextIterator, UseChunked, ProgressCb, NewSent, Total
                    );
                {error, Reason} ->
                    nhttp_error:send_error(Reason)
            end;
        fin ->
            case UseChunked of
                true ->
                    nhttp_sock:send(Socket, <<"0\r\n\r\n">>);
                false ->
                    ok
            end;
        {error, Reason} ->
            nhttp_error:upload_error(Reason)
    end.

%%%-----------------------------------------------------------------------------
%% INTERNAL: HTTP/2 STREAMING UPLOAD
%%%-----------------------------------------------------------------------------
-doc """
Execute an HTTP/2 streaming upload: the HEADERS frame, then the body
through the codec send queue, then the response.
""".
-spec do_h2_streaming_upload(
    nhttp_sock:t(),
    nhttp_lib:request(),
    stream_iterator(),
    non_neg_integer() | unknown,
    nhttpc:opts(),
    timeout()
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
do_h2_streaming_upload(Socket, Req, Iterator, Size, Opts, Timeout) ->
    Deadline = h2_deadline(Timeout),
    H2Conn0 = nhttp_h2:new(client, nhttpc_h2:codec_settings()),
    Preface = nhttp_h2:preface(H2Conn0),
    Headers = request_to_h2_headers_with_size(Req, Size),
    ProgressCb = maps:get(on_upload_progress, Opts, undefined),
    maybe
        ok ?= nhttpc_h2:send_with_error(Socket, Preface),
        {ok, H2Conn1} ?= nhttpc_request:recv_h2_settings(Socket, H2Conn0, Timeout),
        {ok, StreamId, H2Conn2} = nhttp_h2:open_stream(H2Conn1),
        {ok, H2Conn3, HeaderFrame} ?=
            nhttpc_h2:wrap_h2_send_result(
                nhttp_h2:send_headers(H2Conn2, StreamId, Headers, nofin)
            ),
        ok ?= nhttpc_h2:send_with_error(Socket, HeaderFrame),
        Upload = new_h2_upload(Socket, H2Conn3, StreamId, Timeout, Deadline, ProgressCb, Size),
        {ok, FinalH2Conn, Events} ?= stream_h2_upload_data(Iterator, Upload),
        recv_h2_response(Socket, FinalH2Conn, StreamId, Timeout, Events)
    end.

-spec handle_h2_response_events(
    nhttp_sock:t(),
    nhttp_h2:conn(),
    nhttp_lib:stream_id(),
    timeout(),
    nhttpc_h2:h2_response_acc(),
    [nhttp_h2:event()]
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
handle_h2_response_events(Socket, H2Conn, StreamId, Timeout, Acc, Events) ->
    case nhttpc_h2:process_h2_response_events(Events, StreamId, Acc, infinity) of
        {continue, NewAcc} ->
            recv_h2_response_loop(Socket, H2Conn, StreamId, Timeout, NewAcc);
        {done, Resp} ->
            {ok, Resp};
        {error, _} = Error ->
            Error
    end.

-doc """
Receive the HTTP/2 response after the upload. `Events` are the response
events that reached the codec while the body was going out.
""".
-spec recv_h2_response(
    nhttp_sock:t(), nhttp_h2:conn(), nhttp_lib:stream_id(), timeout(), [nhttp_h2:event()]
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
recv_h2_response(Socket, H2Conn, StreamId, Timeout, Events) ->
    Acc = nhttpc_h2:new_response_acc(),
    handle_h2_response_events(Socket, H2Conn, StreamId, Timeout, Acc, Events).

-spec recv_h2_response_loop(
    nhttp_sock:t(),
    nhttp_h2:conn(),
    nhttp_lib:stream_id(),
    timeout(),
    nhttpc_h2:h2_response_acc()
) ->
    {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}.
recv_h2_response_loop(Socket, H2Conn, StreamId, Timeout, Acc) ->
    case nhttp_sock:recv(Socket, 0, Timeout) of
        {ok, Data} ->
            case nhttp_h2:recv(H2Conn, Data) of
                {ok, Events, NewH2Conn} ->
                    handle_h2_response_events(Socket, NewH2Conn, StreamId, Timeout, Acc, Events);
                {ok, Events, NewH2Conn, ToSend} ->
                    case nhttp_sock:send(Socket, ToSend) of
                        ok ->
                            handle_h2_response_events(
                                Socket, NewH2Conn, StreamId, Timeout, Acc, Events
                            );
                        {error, Reason} ->
                            nhttp_error:send_error(Reason)
                    end;
                {error, Reason} ->
                    {error, {http2_error, Reason}}
            end;
        {error, timeout} ->
            nhttp_error:request_timeout(Timeout);
        {error, Reason} ->
            nhttp_error:recv_error(Reason)
    end.

-doc "Build HTTP/2 headers with optional content-length.".
-spec request_to_h2_headers_with_size(nhttp_lib:request(), non_neg_integer() | unknown) ->
    nhttp_lib:headers().
request_to_h2_headers_with_size(Req, Size) ->
    BaseHeaders = nhttpc_h2:request_to_h2_headers(Req),
    case Size of
        unknown ->
            BaseHeaders;
        N when is_integer(N) ->
            case nhttp_headers:has(<<"content-length">>, BaseHeaders) of
                true ->
                    BaseHeaders;
                false ->
                    BaseHeaders ++ [{<<"content-length">>, integer_to_binary(N)}]
            end
    end.

-doc """
Stream the DATA frames of an iterator body. Each chunk is offered to the
codec as it is pulled, and the last frame is an empty one with
END_STREAM. A response that ends first does not stop the iterator. The
request deadline does, and the stream is reset with CANCEL. The
iterator is left alone once the peer resets the stream. An iterator that
fails resets the stream, so the peer discards the part of the body that it
has. A complete response stands after that failure, which goes to the log.
""".
-spec stream_h2_upload_data(stream_iterator(), #h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
stream_h2_upload_data(_Iterator, #h2_upload{state = done} = Upload) ->
    finish_h2_upload(Upload);
stream_h2_upload_data(Iterator, #h2_upload{state = answered} = Upload) ->
    case recv_timeout(Upload) of
        0 ->
            {ok, Upload1} = h2_upload_timed_out(Upload),
            finish_h2_upload(Upload1);
        _Left ->
            pull_h2_chunk(Iterator, Upload)
    end;
stream_h2_upload_data(Iterator, Upload) ->
    pull_h2_chunk(Iterator, Upload).

-spec pull_h2_chunk(stream_iterator(), #h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
pull_h2_chunk(Iterator, Upload) ->
    case Iterator() of
        {ok, Chunk, NextIterator} ->
            maybe
                {ok, Upload1} ?= offer_h2_data(Chunk, iolist_size(Chunk), nofin, Upload),
                stream_h2_upload_data(NextIterator, Upload1)
            end;
        fin ->
            maybe
                {ok, Upload1} ?= offer_h2_data(<<>>, 0, fin, Upload),
                drain_h2_queue(Upload1)
            end;
        {error, Reason} ->
            fail_h2_upload(nhttp_error:upload_error(Reason), Upload)
    end.

-spec fail_h2_upload({error, nhttpc_error:any_reason()}, #h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
fail_h2_upload(Error, #h2_upload{state = sending} = Upload) ->
    ok = cancel_h2_upload(Upload),
    Error;
fail_h2_upload(Error, #h2_upload{state = answered} = Upload) ->
    #h2_upload{socket = Socket, stream_id = StreamId} = Upload,
    ok = nhttpc_upload:report_late_failure(http2, StreamId, nhttp_sock:peername(Socket), Error),
    ok = cancel_h2_upload(Upload),
    finish_h2_upload(Upload).

%%%-----------------------------------------------------------------------------
%% INTERNAL: HTTP/2 SEND QUEUE
%%%-----------------------------------------------------------------------------
-spec abort_h2_upload(#h2_upload{}) -> {error, nhttpc_error:any_reason()}.
abort_h2_upload(Upload) ->
    ok = reset_h2_upload(Upload),
    nhttp_error:stream_refused().

-doc """
Block on the socket for the peer's next frames, hand them to the codec
and write what it drained. A sender that stops reading while it waits
for credit never sees the WINDOW_UPDATE it waits for (RFC 9113 Section
5.2.2). A silent peer is a timeout with octets still queued: the stream
is reset, so the peer discards a request it never processed, and the
caller gets the retryable refusal. Once the response is complete, the
read waits until the request deadline at most, and a failure of the
connection ends the body and keeps the response.
""".
-spec await_h2_credit(#h2_upload{}) -> {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
await_h2_credit(#h2_upload{socket = Socket, h2_conn = H2Conn} = Upload) ->
    case nhttp_sock:recv(Socket, 0, recv_timeout(Upload)) of
        {ok, Data} ->
            case nhttp_h2:recv(H2Conn, Data) of
                {ok, Events, H2Conn1} ->
                    {ok, note_h2_upload_events(Events, Upload#h2_upload{h2_conn = H2Conn1})};
                {ok, Events, H2Conn1, ToSend} ->
                    case nhttp_sock:send(Socket, ToSend) of
                        ok ->
                            {ok,
                                note_h2_upload_events(Events, Upload#h2_upload{h2_conn = H2Conn1})};
                        {error, Reason} ->
                            h2_upload_lost(Upload, nhttp_error:send_error(Reason))
                    end;
                {error, Reason} ->
                    h2_upload_lost(Upload, {error, {http2_error, Reason}})
            end;
        {error, timeout} ->
            h2_upload_timed_out(Upload);
        {error, Reason} ->
            h2_upload_lost(Upload, nhttp_error:recv_error(Reason))
    end.

-doc """
Wait until the peer read the whole body of a request whose response came
first. A PING goes after the last DATA frame, and the peer answers it only
after it read every frame before it (RFC 9113 Section 6.7). The socket
closes after this, and a close with octets in flight can reach the peer as
a TCP reset that drops the end of the body.
""".
-spec confirm_h2_body(#h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
confirm_h2_body(Upload) ->
    send_h2_barrier([], Upload).

-doc """
Cancel the stream of an upload whose source failed, and wait until the
peer read the RST_STREAM. The caller closes the socket next. A close with
unread input becomes a TCP reset, and the reset drops the octets that
still wait in a queue on either side. The RST_STREAM goes with a PING, and
the wait for its ACK ends at the request deadline or after
`?H2_CANCEL_WAIT_MS`, whichever comes first.
""".
-spec cancel_h2_upload(#h2_upload{}) -> ok.
cancel_h2_upload(#h2_upload{h2_conn = H2Conn, stream_id = StreamId} = Upload) ->
    {ok, H2Conn1, RstFrame} = nhttp_h2:send_rst_stream(H2Conn, StreamId, cancel),
    Deadline = cancel_deadline(Upload#h2_upload.deadline),
    Bounded = Upload#h2_upload{h2_conn = H2Conn1, deadline = Deadline},
    {ok, _H2Conn, _Events} = send_h2_barrier(RstFrame, Bounded),
    ok.

-spec cancel_deadline(integer() | infinity) -> integer().
cancel_deadline(infinity) ->
    erlang:monotonic_time(millisecond) + ?H2_CANCEL_WAIT_MS;
cancel_deadline(Deadline) ->
    min(Deadline, erlang:monotonic_time(millisecond) + ?H2_CANCEL_WAIT_MS).

-doc """
Write `Before` and a PING in one write, then read the socket until the
ACK of that PING or the deadline. The peer answers the PING only after it
read every frame before it (RFC 9113 Section 6.7). A failure of the
connection ends the wait.
""".
-spec send_h2_barrier(iodata(), #h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
send_h2_barrier(Before, #h2_upload{socket = Socket, h2_conn = H2Conn} = Upload) ->
    Opaque = <<(erlang:unique_integer()):64>>,
    {ok, H2Conn1, Frame} = nhttp_h2:send_ping(H2Conn, Opaque),
    Confirming = Upload#h2_upload{h2_conn = H2Conn1, state = confirming, ping = Opaque},
    case nhttp_sock:send(Socket, [Before, Frame]) of
        ok -> await_h2_ack(Confirming);
        {error, _Reason} -> finish_h2_upload(Confirming)
    end.

-spec await_h2_ack(#h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
await_h2_ack(#h2_upload{state = confirming} = Upload) ->
    maybe
        {ok, Upload1} ?= await_h2_credit(Upload),
        await_h2_ack(Upload1)
    end;
await_h2_ack(#h2_upload{state = done} = Upload) ->
    finish_h2_upload(Upload).

-doc """
Read the socket until the codec holds no octets of the stream. The
peer's credit drains the queue, and END_STREAM rides the last frame. A
body that outlived its response ends with the PING of `confirm_h2_body/1`.
""".
-spec drain_h2_queue(#h2_upload{}) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
drain_h2_queue(#h2_upload{state = done} = Upload) ->
    finish_h2_upload(Upload);
drain_h2_queue(#h2_upload{h2_conn = H2Conn, stream_id = StreamId, state = State} = Upload) ->
    case {nhttp_h2:send_buffer_bytes(H2Conn, StreamId), State} of
        {0, sending} ->
            finish_h2_upload(Upload);
        {0, answered} ->
            confirm_h2_body(Upload);
        {_Held, _State} ->
            maybe
                {ok, Upload1} ?= await_h2_credit(Upload),
                drain_h2_queue(Upload1)
            end
    end.

-spec finish_h2_upload(#h2_upload{}) -> {ok, nhttp_h2:conn(), [nhttp_h2:event()]}.
finish_h2_upload(#h2_upload{h2_conn = H2Conn, events = Events}) ->
    {ok, H2Conn, lists:reverse(Events)}.

-doc """
The request deadline of a oneshot HTTP/2 request, in monotonic
milliseconds. A caller takes it before the SETTINGS exchange, so the wait
for the SETTINGS of the peer counts.
""".
-spec h2_deadline(timeout()) -> integer() | infinity.
h2_deadline(infinity) -> infinity;
h2_deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

-doc """
End the upload on a failure of the connection. Before the response it is
the error of the request. After the response the body ends with the
connection, and the response stands.
""".
-spec h2_upload_lost(#h2_upload{}, {error, nhttpc_error:any_reason()}) ->
    {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
h2_upload_lost(#h2_upload{state = sending}, Error) ->
    Error;
h2_upload_lost(#h2_upload{state = answered} = Upload, _Error) ->
    {ok, Upload#h2_upload{state = done}};
h2_upload_lost(#h2_upload{state = confirming} = Upload, _Error) ->
    {ok, Upload#h2_upload{state = done}}.

-doc """
A read waited its whole time. Before the response the request is refused.
A body that outlived its response is cancelled at the deadline, and a
PING with no answer leaves the body to the peer.
""".
-spec h2_upload_timed_out(#h2_upload{}) -> {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
h2_upload_timed_out(#h2_upload{state = sending} = Upload) ->
    abort_h2_upload(Upload);
h2_upload_timed_out(#h2_upload{state = answered} = Upload) ->
    ok = reset_h2_upload(Upload),
    {ok, Upload#h2_upload{state = done}};
h2_upload_timed_out(#h2_upload{state = confirming} = Upload) ->
    {ok, Upload#h2_upload{state = done}}.

-doc """
Keep an event for the response loop. `answered`: the response of the
stream is complete, and the body goes on. `done`: the stream or the
connection ended, and the body stops.
""".
-spec keep_h2_event(nhttp_h2:event(), none | answered | done, #h2_upload{}) -> #h2_upload{}.
keep_h2_event(Event, none, #h2_upload{events = Events} = Upload) ->
    Upload#h2_upload{events = [Event | Events]};
keep_h2_event(Event, answered, #h2_upload{events = Events, state = sending} = Upload) ->
    Upload#h2_upload{events = [Event | Events], state = answered};
keep_h2_event(Event, answered, #h2_upload{events = Events} = Upload) ->
    Upload#h2_upload{events = [Event | Events]};
keep_h2_event(Event, done, #h2_upload{events = Events} = Upload) ->
    Upload#h2_upload{events = [Event | Events], state = done}.

-spec h2_response_end(nhttp_h2:fin()) -> none | answered.
h2_response_end(nofin) -> none;
h2_response_end(fin) -> answered.

-spec new_h2_upload(
    nhttp_sock:t(),
    nhttp_h2:conn(),
    nhttp_lib:stream_id(),
    timeout(),
    integer() | infinity,
    on_upload_progress_callback() | undefined,
    non_neg_integer() | unknown
) -> #h2_upload{}.
new_h2_upload(Socket, H2Conn, StreamId, Timeout, Deadline, ProgressCb, Total) ->
    #h2_upload{
        socket = Socket,
        h2_conn = H2Conn,
        stream_id = StreamId,
        timeout = Timeout,
        deadline = Deadline,
        slice = nhttpc_h2:max_send_buffer(),
        progress_cb = ProgressCb,
        total = Total
    }.

-spec note_h2_sent(non_neg_integer(), #h2_upload{}) -> #h2_upload{}.
note_h2_sent(0, Upload) ->
    Upload;
note_h2_sent(Bytes, #h2_upload{sent = Sent, total = Total, progress_cb = ProgressCb} = Upload) ->
    NewSent = Sent + Bytes,
    maybe_call_progress(ProgressCb, NewSent, Total),
    Upload#h2_upload{sent = NewSent}.

-doc """
Account for one event that arrived while the body was going out. The
octets the queue emitted count as sent. Flow-control and connection
events are the codec's. The events of the response are kept for the
response loop, and one that ends the stream ends the upload. An event
of another stream is kept too, for the response loop to skip, because
the poolless codec carries one stream and the loop names the id.
""".
-spec note_h2_upload_event(nhttp_h2:event(), #h2_upload{}) -> #h2_upload{}.
note_h2_upload_event({data_sent, StreamId, Bytes, _Fin}, #h2_upload{stream_id = StreamId} = Up) ->
    note_h2_sent(Bytes, Up);
note_h2_upload_event({data_sent, _OtherStream, _Bytes, _Fin}, Upload) ->
    Upload;
note_h2_upload_event({window_update, _StreamId, _Increment}, Upload) ->
    Upload;
note_h2_upload_event({settings, _Settings}, Upload) ->
    Upload;
note_h2_upload_event(settings_ack, Upload) ->
    Upload;
note_h2_upload_event({ping, _Data}, Upload) ->
    Upload;
note_h2_upload_event({ping_ack, Opaque}, #h2_upload{ping = Opaque, state = confirming} = Up) ->
    Up#h2_upload{state = done};
note_h2_upload_event({ping_ack, _Data}, Upload) ->
    Upload;
note_h2_upload_event({goaway, _LastStreamId, _Code, _Debug} = Event, Upload) ->
    keep_h2_event(Event, done, Upload);
note_h2_upload_event(
    {response, StreamId, _Resp, Fin} = Event, #h2_upload{stream_id = StreamId} = Up
) ->
    keep_h2_event(Event, h2_response_end(Fin), Up);
note_h2_upload_event({data, StreamId, _Data, Fin} = Event, #h2_upload{stream_id = StreamId} = Up) ->
    keep_h2_event(Event, h2_response_end(Fin), Up);
note_h2_upload_event(
    {trailers, StreamId, _Trailers} = Event, #h2_upload{stream_id = StreamId} = Up
) ->
    keep_h2_event(Event, answered, Up);
note_h2_upload_event(
    {stream_reset, StreamId, _Code} = Event, #h2_upload{stream_id = StreamId} = Up
) ->
    keep_h2_event(Event, done, Up);
note_h2_upload_event(
    {stream_closed, StreamId, _Code} = Event, #h2_upload{stream_id = StreamId} = Up
) ->
    keep_h2_event(Event, done, Up);
note_h2_upload_event({stream_refused, StreamId} = Event, #h2_upload{stream_id = StreamId} = Up) ->
    keep_h2_event(Event, done, Up);
note_h2_upload_event({request, _StreamId, _Request, _Fin} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({response, _OtherStream, _Resp, _Fin} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({data, _OtherStream, _Data, _Fin} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({trailers, _OtherStream, _Trailers} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({stream_reset, _OtherStream, _Code} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({stream_closed, _OtherStream, _Code} = Event, Upload) ->
    keep_h2_event(Event, none, Upload);
note_h2_upload_event({stream_refused, _OtherStream} = Event, Upload) ->
    keep_h2_event(Event, none, Upload).

-spec note_h2_upload_events([nhttp_h2:event()], #h2_upload{}) -> #h2_upload{}.
note_h2_upload_events(Events, Upload) ->
    lists:foldl(fun note_h2_upload_event/2, Upload, Events).

-doc """
Offer `Size` octets of `Data` to the codec, in slices of at most the
send queue bound. A slice above the bound can never be accepted, and a
slice at the bound is accepted once the queue has drained enough.
""".
-spec offer_h2_data(iodata(), non_neg_integer(), nhttp_h2:fin(), #h2_upload{}) ->
    {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
offer_h2_data(_Data, _Size, _Fin, #h2_upload{state = done} = Upload) ->
    {ok, Upload};
offer_h2_data(Data, Size, Fin, #h2_upload{slice = Slice} = Upload) when Size =< Slice ->
    offer_h2_slice(Data, Size, Fin, Upload);
offer_h2_data(Data, Size, Fin, #h2_upload{slice = Slice} = Upload) ->
    <<Head:Slice/binary, Rest/binary>> = iolist_to_binary(Data),
    maybe
        {ok, Upload1} ?= offer_h2_slice(Head, Slice, nofin, Upload),
        offer_h2_data(Rest, Size - Slice, Fin, Upload1)
    end.

-doc """
Offer one slice. The frames the credit pays for go out at once and the
rest waits in the codec. A full queue blocks on the socket until the
peer's credit drains it, then offers the slice again.
""".
-spec offer_h2_slice(iodata(), non_neg_integer(), nhttp_h2:fin(), #h2_upload{}) ->
    {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
offer_h2_slice(Data, Size, Fin, #h2_upload{h2_conn = H2Conn, stream_id = StreamId} = Upload) ->
    Held = nhttp_h2:send_buffer_bytes(H2Conn, StreamId),
    case nhttp_h2:send_data(H2Conn, StreamId, Data, Fin) of
        {ok, H2Conn1, Frames} ->
            write_h2_frames(Frames, Size, Upload#h2_upload{h2_conn = H2Conn1});
        {queued, H2Conn1, Frames, Buffered} ->
            Emitted = Size - (Buffered - Held),
            write_h2_frames(Frames, Emitted, Upload#h2_upload{h2_conn = H2Conn1});
        {error, send_buffer_full} ->
            maybe
                {ok, Upload1} ?= await_h2_credit(Upload),
                offer_h2_data(Data, Size, Fin, Upload1)
            end;
        {error, Reason} ->
            {error, {http2_error, Reason}}
    end.

-doc """
Send a body the caller holds in memory on an open stream, and read the
socket until every octet is on the wire. An empty body sends nothing,
because the HEADERS frame of such a request carries END_STREAM. The
result carries the response events the peer sent meanwhile, for the
response loop to continue with. `Timeout` bounds each read before the
response, and `Deadline` bounds a body that outlives it.
""".
-spec send_h2_body(
    nhttp_sock:t(),
    nhttp_h2:conn(),
    nhttp_lib:stream_id(),
    iodata(),
    timeout(),
    integer() | infinity
) ->
    {ok, nhttp_h2:conn(), [nhttp_h2:event()]} | {error, nhttpc_error:any_reason()}.
send_h2_body(Socket, H2Conn, StreamId, Body, Timeout, Deadline) ->
    case iolist_size(Body) of
        0 ->
            {ok, H2Conn, []};
        Size ->
            Upload = new_h2_upload(Socket, H2Conn, StreamId, Timeout, Deadline, undefined, Size),
            maybe
                {ok, Upload1} ?= offer_h2_data(Body, Size, fin, Upload),
                drain_h2_queue(Upload1)
            end
    end.

-doc """
Cancel the stream of an upload that cannot end its body. A write error
changes nothing: the caller closes the socket after the error.
""".
-spec reset_h2_upload(#h2_upload{}) -> ok.
reset_h2_upload(#h2_upload{socket = Socket, h2_conn = H2Conn, stream_id = StreamId}) ->
    {ok, _H2Conn1, RstFrame} = nhttp_h2:send_rst_stream(H2Conn, StreamId, cancel),
    case nhttp_sock:send(Socket, RstFrame) of
        ok -> ok;
        {error, _Reason} -> ok
    end.

-doc """
The time one read waits. Before the response it is the request timeout,
for each read. After it, the read ends at the request deadline.
""".
-spec recv_timeout(#h2_upload{}) -> timeout().
recv_timeout(#h2_upload{state = sending, timeout = Timeout}) ->
    Timeout;
recv_timeout(#h2_upload{deadline = infinity}) ->
    infinity;
recv_timeout(#h2_upload{deadline = Deadline}) ->
    max(0, Deadline - erlang:monotonic_time(millisecond)).

-spec write_h2_frames(iodata(), non_neg_integer(), #h2_upload{}) ->
    {ok, #h2_upload{}} | {error, nhttpc_error:any_reason()}.
write_h2_frames([], 0, Upload) ->
    {ok, Upload};
write_h2_frames(Frames, Emitted, #h2_upload{socket = Socket} = Upload) ->
    case nhttp_sock:send(Socket, Frames) of
        ok ->
            {ok, note_h2_sent(Emitted, Upload)};
        {error, Reason} ->
            h2_upload_lost(Upload, nhttp_error:send_error(Reason))
    end.

%%%-----------------------------------------------------------------------------
%% INTERNAL: HTTP/3 STREAMING UPLOAD
%%%-----------------------------------------------------------------------------
-doc """
The header list and the source of a oneshot HTTP/3 upload. The process
that calls this function opens a file source, and only that process can
read it.
""".
-spec h3_upload(nhttp_lib:request(), nhttpc:opts()) ->
    {ok, nhttp_lib:headers(), h3_source()} | {error, nhttpc_error:any_reason()}.
h3_upload(#{body := StreamBody} = Req, Opts) ->
    {ok, Source, StreamBodyOpts} = get_stream_source(StreamBody),
    maybe
        {ok, Iterator, Size} ?= prepare_stream_source(Source, StreamBodyOpts),
        {ok, request_to_h3_headers_with_size(Req, Size), #h3_source{
            iterator = Iterator,
            progress_cb = maps:get(on_upload_progress, Opts, undefined),
            total = Size
        }}
    end.

-spec request_to_h3_headers_with_size(nhttp_lib:request(), non_neg_integer() | unknown) ->
    nhttp_lib:headers().
request_to_h3_headers_with_size(Req, Size) ->
    BaseHeaders = nhttpc_h3:request_to_h3_headers(Req),
    case Size of
        unknown ->
            BaseHeaders;
        N when is_integer(N) ->
            case nhttp_headers:has(<<"content-length">>, BaseHeaders) of
                true ->
                    BaseHeaders;
                false ->
                    BaseHeaders ++ [{<<"content-length">>, integer_to_binary(N)}]
            end
    end.

-doc """
Report the last chunk as sent, and take the next one. Call it only when
QUIC took every octet of the last chunk. A source or a progress callback
that raises fails as the source of a shared connection does: with the
exit reason of a process that raises the same way.
""".
-spec next_h3_chunk(h3_source()) ->
    {ok, binary(), h3_source()} | fin | {error, nhttpc_error:any_reason()}.
next_h3_chunk(#h3_source{iterator = Iterator} = Source) ->
    try
        Source1 = report_h3_chunk(Source),
        case Iterator() of
            {ok, Chunk, NextIterator} ->
                Octets = iolist_to_binary(Chunk),
                {ok, Octets, Source1#h3_source{iterator = NextIterator, chunk = byte_size(Octets)}};
            fin ->
                fin;
            {error, Reason} ->
                nhttp_error:upload_error(Reason)
        end
    catch
        Class:Raised:Stack -> nhttp_error:upload_error(exit_reason(Class, Raised, Stack))
    end.

-spec report_h3_chunk(h3_source()) -> h3_source().
report_h3_chunk(#h3_source{chunk = none} = Source) ->
    Source;
report_h3_chunk(#h3_source{chunk = Size, sent = Sent, total = Total} = Source) ->
    maybe_call_progress(Source#h3_source.progress_cb, Sent + Size, Total),
    Source#h3_source{chunk = none, sent = Sent + Size}.

-spec exit_reason(error | exit | throw, term(), [tuple()]) -> term().
exit_reason(error, Reason, Stack) -> {Reason, Stack};
exit_reason(exit, Reason, _Stack) -> Reason;
exit_reason(throw, Reason, Stack) -> {{nocatch, Reason}, Stack}.

%%%-----------------------------------------------------------------------------
%% INTERNAL: HELPERS
%%%-----------------------------------------------------------------------------
-doc "Add header if not already present.".
-spec add_header_if_missing(binary(), binary(), nhttp_lib:headers()) -> nhttp_lib:headers().
add_header_if_missing(Name, Value, Headers) ->
    case nhttp_headers:has(Name, Headers) of
        true -> Headers;
        false -> [{Name, Value} | Headers]
    end.

-doc "Encode headers to iolist.".
-spec encode_headers_iolist(nhttp_lib:headers()) -> iolist().
encode_headers_iolist(Headers) ->
    [[Name, <<": ">>, Value, <<"\r\n">>] || {Name, Value} <- Headers].

-doc "Call upload progress callback if provided.".
-spec maybe_call_progress(
    on_upload_progress_callback() | undefined,
    non_neg_integer(),
    non_neg_integer() | unknown
) ->
    ok.
maybe_call_progress(undefined, _Sent, _Total) ->
    ok;
maybe_call_progress(Callback, Sent, Total) when is_function(Callback, 2) ->
    Callback(Sent, Total).
