-module(nhttpc_h3).

-moduledoc """
HTTP/3 protocol utilities for the nhttpc client.

This module provides HTTP/3-specific utilities for request/response handling:
- Converting `t:nhttp_lib:request/0` maps to HTTP/3 pseudo-headers
- Error wrapping helpers for maybe expressions
- Response event accumulation and processing
- H3 error code mapping (RFC 9114)

Response and trailers come pre-decoded from `nhttp_h3:recv/4` as
`t:nhttp_lib:response/0` maps and `t:nhttp_lib:headers/0` lists. No local
header-to-response conversion is needed.
""".

%%%-----------------------------------------------------------------------------
%% EXPORTS - REQUEST CONVERSION
%%%-----------------------------------------------------------------------------
-export([
    request_to_h3_headers/1,
    request_to_h3_headers/3
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - ERROR HELPERS
%%%-----------------------------------------------------------------------------
-export([
    h3_error_to_code/1,
    wrap_h3_send_result/2
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - H3 RESPONSE EVENT PROCESSING
%%%-----------------------------------------------------------------------------
-export([
    new_response_acc/0,
    process_h3_response_events/3
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - ACTION EXECUTION (LIBRARY MODE)
%%%-----------------------------------------------------------------------------
-export([
    execute_actions_flush/2,
    execute_actions_noflush/2
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - REQUEST BODY
%%%-----------------------------------------------------------------------------
-export([
    next_body_frame/4,
    offer_capped/4
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - TLS
%%%-----------------------------------------------------------------------------
-export([
    client_tls_opts/1
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - PEER STREAMS
%%%-----------------------------------------------------------------------------
-export([
    peer_stream_opened/2,
    stop_if_ignored/4,
    stop_stream_read/3
]).

%%%-----------------------------------------------------------------------------
%% INCLUDES
%%%-----------------------------------------------------------------------------
-include_lib("public_key/include/public_key.hrl").

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([h3_response_acc/0, offer/0]).

-type h3_response_acc() :: #{
    response := nhttp_lib:response() | undefined,
    body_acc := [binary()],
    acc_size := non_neg_integer()
}.

-type offer() ::
    {sent, nquic:ctx()}
    | {partial, iodata(), nquic:ctx()}
    | {error, nquic_error:any_reason(), nquic:ctx()}.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(MAX_DATA_PAYLOAD, 16384).

%%%-----------------------------------------------------------------------------
%% REQUEST CONVERSION
%%%-----------------------------------------------------------------------------
-doc """
Convert request map to HTTP/3 request headers.

Uses "https" as the default scheme. Extracts host header for :authority.
""".
-spec request_to_h3_headers(nhttp_lib:request()) -> nhttp_lib:headers().
request_to_h3_headers(#{method := Method, path := Path, headers := Headers}) ->
    Authority = proplists:get_value(<<"host">>, Headers, <<>>),
    request_to_h3_headers_impl(Method, Path, <<"https">>, Authority, Headers).

-doc """
Convert request map to HTTP/3 request headers with explicit scheme and authority.
Used when scheme and authority are already known from connection state.
""".
-spec request_to_h3_headers(nhttp_lib:request(), binary(), binary()) -> nhttp_lib:headers().
request_to_h3_headers(
    #{method := Method, path := Path, headers := Headers}, Scheme, Authority
) ->
    request_to_h3_headers_impl(Method, Path, Scheme, Authority, Headers).

-spec request_to_h3_headers_impl(
    nhttp_lib:method(), binary(), binary(), binary(), nhttp_lib:headers()
) ->
    nhttp_lib:headers().
request_to_h3_headers_impl(Method, Path, Scheme, Authority, Headers) ->
    PseudoHeaders = [
        {<<":method">>, nhttp_lib:encode_method(Method)},
        {<<":path">>, Path},
        {<<":scheme">>, Scheme},
        {<<":authority">>, Authority}
    ],
    RegularHeaders = nhttp_headers:delete(<<"host">>, Headers),
    PseudoHeaders ++ RegularHeaders.

%%%-----------------------------------------------------------------------------
%% ERROR HELPERS
%%%-----------------------------------------------------------------------------
-doc """
Map H3 error code atom to numeric code (RFC 9114 Section 8.1).
""".
-dialyzer({no_match, h3_error_to_code/1}).
-spec h3_error_to_code(nhttp_h3:h3_error_code()) -> non_neg_integer().
h3_error_to_code(h3_no_error) -> 16#0100;
h3_error_to_code(h3_general_protocol_error) -> 16#0101;
h3_error_to_code(h3_internal_error) -> 16#0102;
h3_error_to_code(h3_stream_creation_error) -> 16#0103;
h3_error_to_code(h3_closed_critical_stream) -> 16#0104;
h3_error_to_code(h3_frame_unexpected) -> 16#0105;
h3_error_to_code(h3_frame_error) -> 16#0106;
h3_error_to_code(h3_excessive_load) -> 16#0107;
h3_error_to_code(h3_id_error) -> 16#0108;
h3_error_to_code(h3_settings_error) -> 16#0109;
h3_error_to_code(h3_missing_settings) -> 16#010a;
h3_error_to_code(h3_request_rejected) -> 16#010b;
h3_error_to_code(h3_request_cancelled) -> 16#010c;
h3_error_to_code(h3_request_incomplete) -> 16#010d;
h3_error_to_code(h3_message_error) -> 16#010e;
h3_error_to_code(h3_connect_error) -> 16#010f;
h3_error_to_code(h3_version_fallback) -> 16#0110;
h3_error_to_code(qpack_decompression_failed) -> 16#0200;
h3_error_to_code(qpack_encoder_stream_error) -> 16#0201;
h3_error_to_code(qpack_decoder_stream_error) -> 16#0202.

-doc """
Turn a codec error of a send into the error of `nhttpc_error:from_h3/1`,
with the QUIC context of the exchange. Used with maybe expressions.
""".
-spec wrap_h3_send_result(
    {ok, nhttp_h3:conn(), [nhttp_h3:action()]} | {error, nhttp_h3:h3_error()}, nquic:ctx()
) ->
    {ok, nhttp_h3:conn(), [nhttp_h3:action()]} | {error, nhttpc_error:any_reason(), nquic:ctx()}.
wrap_h3_send_result({ok, _, _} = Ok, _Ctx) ->
    Ok;
wrap_h3_send_result({error, Reason}, Ctx) ->
    {error, Error} = nhttpc_error:from_h3(Reason),
    {error, Error, Ctx}.

%%%-----------------------------------------------------------------------------
%% H3 RESPONSE EVENT PROCESSING
%%%-----------------------------------------------------------------------------
-doc "Create a new empty response accumulator.".
-spec new_response_acc() -> h3_response_acc().
new_response_acc() ->
    #{response => undefined, body_acc => [], acc_size => 0}.

-doc """
Process H3 response events for a single stream.
Returns:
- `{continue, NewAcc}` - need more events
- `{done, nhttp_lib:response()}` - complete response received
- `{error, nhttpc_error:any_reason()}` - error occurred (stream reset, goaway, size exceeded)
""".
-spec process_h3_response_events(
    [nhttp_h3:event()],
    nhttp_lib:stream_id(),
    h3_response_acc()
) ->
    {continue, h3_response_acc()}
    | {done, nhttp_lib:response()}
    | {error, nhttpc_error:any_reason()}.
process_h3_response_events([], _StreamId, Acc) ->
    {continue, Acc};
process_h3_response_events([Event | Rest], StreamId, Acc) ->
    case Event of
        {response, StreamId, Response, fin} ->
            {done, Response#{body => <<>>}};
        {response, StreamId, Response, nofin} ->
            NewAcc = Acc#{response => Response},
            process_h3_response_events(Rest, StreamId, NewAcc);
        {data, StreamId, Data, fin} ->
            #{response := Response, body_acc := BodyAcc} = Acc,
            Body = iolist_to_binary(lists:reverse([Data | BodyAcc])),
            {done, Response#{body => Body}};
        {data, StreamId, Data, nofin} ->
            #{body_acc := BodyAcc, acc_size := AccSize} = Acc,
            DataSize = byte_size(Data),
            NewAcc = Acc#{
                body_acc => [Data | BodyAcc],
                acc_size => AccSize + DataSize
            },
            process_h3_response_events(Rest, StreamId, NewAcc);
        {trailers, StreamId, Trailers} ->
            #{response := Response, body_acc := BodyAcc} = Acc,
            Body = iolist_to_binary(lists:reverse(BodyAcc)),
            {done, Response#{body => Body, trailers => Trailers}};
        {stream_reset, StreamId, ErrorCode} ->
            stream_reset_to_error(ErrorCode);
        {goaway, _LastStreamId, _ErrorCode, _Reason} ->
            {error, {http3_error, {goaway, retryable}}};
        _ ->
            process_h3_response_events(Rest, StreamId, Acc)
    end.

-spec stream_reset_to_error(non_neg_integer()) -> {error, nhttpc_error:any_reason()}.
stream_reset_to_error(16#010c) ->
    {error, cancelled};
stream_reset_to_error(16#010b) ->
    {error, {refused, retryable}};
stream_reset_to_error(ErrorCode) ->
    {error, {http3_error, {stream_reset, ErrorCode}}}.

%%%-----------------------------------------------------------------------------
%% ACTION EXECUTION (LIBRARY MODE)
%%%-----------------------------------------------------------------------------
-doc """
Execute H3 actions with flush after each send (library mode).
Used for one-time setup (H3 connection init) where batching is not needed.
Each send operation flushes to the network immediately.
""".
-spec execute_actions_flush(nquic:ctx(), [nhttp_h3:action()]) ->
    {ok, nquic:ctx()} | {error, nhttpc_error:any_reason()} | {close, non_neg_integer()}.
execute_actions_flush(Ctx, []) ->
    {ok, Ctx};
execute_actions_flush(Ctx, [{send, StreamId, Data} | Rest]) ->
    case nquic_lib:send(Ctx, StreamId, Data) of
        {ok, Ctx1} -> execute_actions_flush(Ctx1, Rest);
        {error, _} = Error -> Error;
        {error, Reason, _Ctx1} -> {error, Reason}
    end;
execute_actions_flush(Ctx, [{send_fin, StreamId, Data} | Rest]) ->
    case nquic_lib:send_fin(Ctx, StreamId, Data) of
        {ok, Ctx1} -> execute_actions_flush(Ctx1, Rest);
        {error, _} = Error -> Error;
        {error, Reason, _Ctx1} -> {error, Reason}
    end;
execute_actions_flush(_Ctx, [{close_connection, Code, _Reason} | _Rest]) ->
    {close, Code}.

-doc """
Execute H3 actions without flushing FIN sends (library mode).
Used for request batching. Non-FIN sends (control/encoder/decoder streams)
are sent immediately via `lib_send/3`. FIN sends use `lib_send_fin_noflush/3`
so the caller can batch multiple requests before a single
`nquic_lib:flush_notimers/1`.
""".
-spec execute_actions_noflush(nquic:ctx(), [nhttp_h3:action()]) ->
    {ok, nquic:ctx()}
    | {error, nhttpc_error:any_reason(), nquic:ctx()}
    | {close, non_neg_integer(), nquic:ctx()}.
execute_actions_noflush(Ctx, []) ->
    {ok, Ctx};
execute_actions_noflush(Ctx, [{send, StreamId, Data} | Rest]) ->
    case nquic_lib:send(Ctx, StreamId, Data) of
        {ok, Ctx1} -> execute_actions_noflush(Ctx1, Rest);
        {error, Reason} -> {error, Reason, Ctx};
        {error, _, _} = Error -> Error
    end;
execute_actions_noflush(Ctx, [{send_fin, StreamId, Data} | Rest]) ->
    case nquic_lib:send_fin_noflush(Ctx, StreamId, Data) of
        {ok, Ctx1} -> execute_actions_noflush(Ctx1, Rest);
        {error, Reason} -> {error, Reason, Ctx};
        {error, _, _} = Error -> Error
    end;
execute_actions_noflush(Ctx, [{close_connection, Code, _Reason} | _Rest]) ->
    {close, Code, Ctx}.

%%%-----------------------------------------------------------------------------
%% REQUEST BODY
%%%-----------------------------------------------------------------------------
-doc """
Cut the next DATA frame of a request body. The frame carries at most
16384 octets of payload, and the last frame of `Body` carries `LastFin`:
`fin` for a whole body, `nofin` for one piece of a body from a source.
`Rest` is the part of `Body` that is not cut yet. The frames are
sub-binaries of `Body`, so the body is not copied.
""".
-spec next_body_frame(nhttp_h3:conn(), nhttp_lib:stream_id(), binary(), nhttp_h3:fin()) ->
    {ok, nhttp_h3:conn(), [nhttp_h3:action()], binary()} | {error, nhttp_h3:h3_error()}.
next_body_frame(H3Conn, StreamId, Body, LastFin) ->
    {Payload, Rest, Fin} =
        case Body of
            <<Head:?MAX_DATA_PAYLOAD/binary, Tail/binary>> when byte_size(Tail) > 0 ->
                {Head, Tail, nofin};
            _ ->
                {Body, <<>>, LastFin}
        end,
    case nhttp_h3:send_data(H3Conn, StreamId, Payload, Fin) of
        {ok, H3Conn1, Actions} -> {ok, H3Conn1, Actions, Rest};
        {error, _} = Error -> Error
    end.

-doc """
Offer one frame of `StreamId` to QUIC without a flush. nquic queues the
first octets that the connection window, the stream window and its send
buffer allow, and sends FIN only with the last octet of a `fin` frame. A
flow control limit is not an error: `{partial, Tail, Ctx}` holds the
octets that QUIC did not take. Send them after the next
`{stream_writable, StreamId}` event, before any later frame of the
stream.
""".
-spec offer_capped(nquic:ctx(), nhttp_lib:stream_id(), iodata(), nhttp_h3:fin()) -> offer().
offer_capped(Ctx, StreamId, Frame, Fin) ->
    Size = iolist_size(Frame),
    case nquic_lib:send_capped_noflush(Ctx, StreamId, Frame, Fin) of
        {ok, Size, Ctx1} -> {sent, Ctx1};
        {ok, Queued, Ctx1} -> {partial, drop_octets(Queued, Frame), Ctx1};
        {error, Reason, Ctx1} -> {error, Reason, Ctx1};
        {error, Reason} -> {error, Reason, Ctx}
    end.

-spec drop_octets(non_neg_integer(), iodata()) -> iodata().
drop_octets(0, IoData) ->
    IoData;
drop_octets(Count, Bin) when is_binary(Bin) ->
    binary:part(Bin, Count, byte_size(Bin) - Count);
drop_octets(Count, [Byte | Tail]) when is_integer(Byte) ->
    drop_octets(Count - 1, Tail);
drop_octets(Count, [Head | Tail]) ->
    case iolist_size(Head) of
        Size when Size =< Count -> drop_octets(Count - Size, Tail);
        _ -> [drop_octets(Count, Head) | Tail]
    end.

%%%-----------------------------------------------------------------------------
%% PEER STREAMS
%%%-----------------------------------------------------------------------------
-doc """
Tell the codec that the server opened `StreamId`. A server-initiated bidi
stream is a connection error of type `h3_stream_creation_error`: HTTP/3
defines no use for one, and the client negotiates no extension that does
(RFC 9114 Section 6.1).
""".
-spec peer_stream_opened(nhttp_h3:conn(), nhttp_lib:stream_id()) ->
    {ok, nhttp_h3:conn()} | {error, nhttp_h3:h3_error()}.
peer_stream_opened(_H3Conn, StreamId) when StreamId band 2#11 =:= 2#01 ->
    {error,
        {connection_error, h3_stream_creation_error,
            <<"Server-initiated bidirectional stream (RFC 9114 Section 6.1)">>}};
peer_stream_opened(H3Conn, StreamId) when StreamId band 2#10 =:= 0 ->
    nhttp_h3:stream_opened(H3Conn, StreamId, bidi);
peer_stream_opened(H3Conn, StreamId) ->
    nhttp_h3:stream_opened(H3Conn, StreamId, uni).

-doc """
Abort the read of a uni stream of an unknown or reserved type with
`h3_stream_creation_error` (RFC 9114 Section 6.2). `H3Conn` is the codec
after a read of `StreamId`, and `WasIgnored` is `nhttp_h3:stream_ignored/2`
before that read. Only the read that classifies the stream stops it, so
STOP_SENDING goes out one time.
""".
-spec stop_if_ignored(nquic:ctx(), nhttp_lib:stream_id(), boolean(), nhttp_h3:conn()) ->
    nquic:ctx().
stop_if_ignored(Ctx, _StreamId, true, _H3Conn) ->
    Ctx;
stop_if_ignored(Ctx, StreamId, false, H3Conn) ->
    case nhttp_h3:stream_ignored(H3Conn, StreamId) of
        true -> stop_stream_read(Ctx, StreamId, h3_stream_creation_error);
        false -> Ctx
    end.

-doc """
Abort the read of `StreamId` with STOP_SENDING and `Code`. The data that
nquic holds for the stream is dropped and its credit goes back to the
peer. A stream that nquic already closed needs nothing.
`nquic_lib:stop_sending/3` flushes, so the returned context replaces the
one passed in.
""".
-spec stop_stream_read(nquic:ctx(), nhttp_lib:stream_id(), nhttp_h3:h3_error_code()) ->
    nquic:ctx().
stop_stream_read(Ctx, StreamId, Code) ->
    case nquic_lib:stop_sending(Ctx, StreamId, h3_error_to_code(Code)) of
        {ok, Ctx1} -> Ctx1;
        {error, stream_not_found} -> Ctx
    end.

%%%-----------------------------------------------------------------------------
%% TLS
%%%-----------------------------------------------------------------------------
-doc """
The TLS options of a QUIC connect, from the `tls` option of the caller
or from connection options that carry its keys at the top level. The
defaults are those of HTTP/1.1 and HTTP/2: `verify_peer`, and the CA
certificates of the system when the caller gives neither `cacerts` nor
`cacertfile`. The nquic client reads `cacerts` only, so a `cacertfile`
is read here. An unreadable file is the `tls_error` of HTTP/1.1 and
HTTP/2.
""".
-spec client_tls_opts(map()) ->
    {ok, nquic:client_tls_opts()} | {error, {tls_error, nhttpc:tls_reason()}}.
client_tls_opts(Opts) ->
    Verify = maps:get(verify, Opts, verify_peer),
    case ca_certs(Verify, Opts) of
        {ok, CaCerts} ->
            {ok, #{alpn => [<<"h3">>], verify => Verify, cacerts => CaCerts}};
        {error, _} = Error ->
            Error
    end.

-spec ca_certs(verify_none | verify_peer, map()) ->
    {ok, [public_key:der_encoded()]} | {error, {tls_error, nhttpc:tls_reason()}}.
ca_certs(verify_none, _Opts) ->
    {ok, []};
ca_certs(verify_peer, #{cacerts := CaCerts}) ->
    {ok, CaCerts};
ca_certs(verify_peer, #{cacertfile := File}) ->
    case file:read_file(File) of
        {ok, Pem} ->
            {ok, [Der || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(Pem)]};
        {error, Posix} ->
            nhttpc_error:tls_error({options, {cacertfile, File, {error, Posix}}})
    end;
ca_certs(verify_peer, _Opts) ->
    {ok, [Der || #cert{der = Der} <- public_key:cacerts_get()]}.
