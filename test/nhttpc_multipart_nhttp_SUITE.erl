-module(nhttpc_multipart_nhttp_SUITE).

-moduledoc """
Forms from `nhttpc_multipart`, read by `nhttp_req_multipart` over HTTP/1.1,
HTTP/2 and HTTP/3, oneshot and pooled.

The handler of this suite gives each body event to
`nhttp_req_multipart:feed/2`. It keeps a field in memory and writes a part
with a filename to a file of its own. A pooled HTTP/1.1 connection takes
iodata only, so it has no group here.
""".

-behaviour(nhttp_handler).

-include_lib("stdlib/include/assert.hrl").

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CT
%%%-----------------------------------------------------------------------------
-export([
    all/0,
    end_per_group/2,
    end_per_suite/1,
    end_per_testcase/2,
    groups/0,
    init_per_group/2,
    init_per_suite/1,
    init_per_testcase/2,
    suite/0
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CASES
%%%-----------------------------------------------------------------------------
-export([
    fields_keep_their_names_and_values/1,
    file_that_grows_gives_no_complete_part/1,
    files_of_one_field_keep_their_order/1,
    large_file_arrives_in_bounded_memory/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - HANDLER
%%%-----------------------------------------------------------------------------
-export([
    handle_request/2,
    handle_request_body/3,
    init/1
]).

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(LARGE_FILE_SIZE, 67108864).
-define(MAX_BODY, 134217728).
%% Above the stream window of the server on HTTP/2 and HTTP/3, so the server
%% runs its handler before the source can end.
-define(GROWING_FILE_SIZE, 4194304).
-define(CHUNK, 65536).
-define(COMPARE_CHUNK, 1048576).
-define(SAMPLE_OCTETS, 65536).
-define(MEMORY_BOUND, 8 * ?CHUNK).
%% On HTTP/3 the process that owns the QUIC connection runs the source of a
%% oneshot request, and it runs the handler in the server.
-define(H3_MEMORY_BOUND, 64 * ?CHUNK).
-define(REQUEST_TIMEOUT_MS, 60000).
-define(WAIT_MS, 15000).
-define(SOURCE, 1).
-define(CALLER, 2).

%%%-----------------------------------------------------------------------------
%%% TYPES
%%%-----------------------------------------------------------------------------
-type received() ::
    {field, nhttp_form_data:part_info(), binary()}
    | {file, nhttp_form_data:part_info(), file:filename()}.

-type open_part() ::
    none
    | {field, nhttp_form_data:part_info(), iodata()}
    | {file, nhttp_form_data:part_info(), file:filename(), file:io_device()}.

-record(upload, {
    observer :: pid(),
    reader :: nhttp_req_multipart:reader(),
    dir :: file:filename(),
    part = none :: open_part(),
    received = [] :: [received()],
    unsampled = ?SAMPLE_OCTETS :: non_neg_integer(),
    peak = 0 :: non_neg_integer()
}).

-type state() :: #{multipart := nhttp_req_multipart:opts(), dir := file:filename()}.

%%%-----------------------------------------------------------------------------
%%% CT CALLBACKS
%%%-----------------------------------------------------------------------------

suite() ->
    [{timetrap, {minutes, 3}}].

all() ->
    [{group, Group} || {Group, _Opts, _Cases} <- groups()].

groups() ->
    Cases = [
        fields_keep_their_names_and_values,
        files_of_one_field_keep_their_order,
        file_that_grows_gives_no_complete_part,
        large_file_arrives_in_bounded_memory
    ],
    [
        {http1_oneshot, [], Cases},
        {http2_oneshot, [], Cases},
        {http2_pool, [], Cases},
        {http3_oneshot, [], Cases},
        {http3_pool, [], Cases}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([crypto, ssl, telemetry, nhttpc]),
    Large = path(Config, "large.bin"),
    ok = write_random(Large, ?LARGE_FILE_SIZE),
    [{large_file, Large} | Config].

end_per_suite(Config) ->
    ok = file:delete(proplists:get_value(large_file, Config)).

init_per_group(http1_oneshot, Config) ->
    start_oneshot(http1_1, Config);
init_per_group(http2_oneshot, Config) ->
    start_oneshot(http2, Config);
init_per_group(http2_pool, Config) ->
    start_pool(multipart_nhttp_http2, http2, Config);
init_per_group(http3_oneshot, Config) ->
    start_oneshot(http3, [
        {source_bound, ?H3_MEMORY_BOUND}, {handler_bound, ?H3_MEMORY_BOUND} | Config
    ]);
init_per_group(http3_pool, Config) ->
    start_pool(multipart_nhttp_http3, http3, [{handler_bound, ?H3_MEMORY_BOUND} | Config]).

end_per_group(_Group, Config) ->
    case proplists:get_value(pool, Config) of
        undefined -> ok;
        Pool -> ok = nhttpc:stop(Pool)
    end,
    nhttpc_test_server:stop(proplists:get_value(server, Config)).

init_per_testcase(_Case, Config) ->
    ok = filelib:ensure_path(received_dir(Config)),
    Config.

end_per_testcase(_Case, Config) ->
    ok = file:del_dir_r(received_dir(Config)).

%%%-----------------------------------------------------------------------------
%%% CASES
%%%-----------------------------------------------------------------------------

%% The sender writes the WHATWG escapes and the reader does no
%% percent-decoding, so the escapes are what the handler reads. A lone CR or
%% LF in a name goes out as CRLF. A value keeps every octet.
fields_keep_their_names_and_values(Config) ->
    Fields = [
        {<<"say \"hi\"">>, <<"say %22hi%22">>, <<"plain">>},
        {<<"a\r\nb">>, <<"a%0D%0Ab">>, <<"line\r\nline\nline\r">>},
        {<<"a\rb\nc">>, <<"a%0D%0Ab%0D%0Ac">>, <<"\r\n--\r\n--x--\r\n">>},
        {<<"año/日本語"/utf8>>, <<"año/日本語"/utf8>>, <<"ñ"/utf8>>},
        {<<"100%25; name=x">>, <<"100%25; name=x">>, <<>>},
        {<<"octets">>, <<"octets">>, list_to_binary(lists:seq(0, 255))}
    ],
    {ok, ContentType, Body} = nhttpc_multipart:form([
        {field, Name, Value}
     || {Name, _Read, Value} <- Fields
    ]),
    {ok, #{status := 200, body := Answer}} = post(Config, ContentType, Body, self()),
    Expected = [
        {field, #{name => Read, content_type => <<"text/plain">>}, Value}
     || {_Name, Read, Value} <- Fields
    ],
    ?assertEqual(Expected, received(Answer)).

files_of_one_field_keep_their_order(Config) ->
    First = path(Config, "first.bin"),
    Second = path(Config, "second.bin"),
    ok = write_random(First, 300001),
    ok = write_random(Second, 100000),
    {ok, ContentType, Body} = nhttpc_multipart:form([
        {file, <<"files">>, First, #{}},
        {file, <<"files">>, Second, #{
            filename => <<"\"año\".csv"/utf8>>, content_type => <<"text/csv">>
        }}
    ]),
    {ok, #{status := 200, body := Answer}} = post(Config, ContentType, Body, self()),
    [{file, FirstInfo, FirstCopy}, {file, SecondInfo, SecondCopy}] = received(Answer),
    ?assertEqual(
        #{
            name => <<"files">>,
            filename => <<"first.bin">>,
            content_type => <<"application/octet-stream">>
        },
        FirstInfo
    ),
    ?assertEqual(
        #{
            name => <<"files">>,
            filename => <<"%22año%22.csv"/utf8>>,
            content_type => <<"text/csv">>
        },
        SecondInfo
    ),
    ?assert(same_octets(First, FirstCopy)),
    ?assert(same_octets(Second, SecondCopy)).

%% The file gets one octet more after the source gave its first chunk of it.
file_that_grows_gives_no_complete_part(Config) ->
    Path = path(Config, "growing.bin"),
    ok = write_random(Path, ?GROWING_FILE_SIZE),
    {ok, ContentType, {stream, Iterator, Opts}} = nhttpc_multipart:form([
        {file, <<"f">>, Path, #{}}
    ]),
    Grow = fun() -> ok = file:write_file(Path, <<"x">>, [append]) end,
    Body = {stream, after_chunks(2, Grow, Iterator), Opts},
    ?assertEqual(
        {error, {body_error, {iterator, {file_size_changed, Path}}}},
        post(Config, ContentType, Body, self())
    ),
    Handler =
        receive
            {form, Pid, started} -> Pid
        after ?WAIT_MS -> ct:fail("the request never reached the handler")
        end,
    Last = last_event(Handler),
    ct:pal("the handler got ~p", [Last]),
    ?assertMatch({failed, {aborted, _Reason}}, Last).

large_file_arrives_in_bounded_memory(Config) ->
    Path = proplists:get_value(large_file, Config),
    {ok, ContentType, {stream, Iterator, Opts}} = nhttpc_multipart:form(
        [
            {field, <<"title">>, <<"Report">>},
            {field, <<"tag">>, <<"one">>},
            {file, <<"report">>, Path, #{content_type => <<"application/pdf">>}},
            {field, <<"tag">>, <<"two">>}
        ],
        #{chunk_size => ?CHUNK}
    ),
    Peaks = atomics:new(2, []),
    Test = self(),
    Started = erlang:monotonic_time(millisecond),
    {Caller, MRef} = spawn_monitor(fun() ->
        Body = {stream, sampled(Iterator, self(), Peaks), Opts},
        exit({result, post(Config, ContentType, Body, Test)})
    end),
    {ok, #{status := 200, body := Answer}} =
        receive
            {'DOWN', MRef, process, Caller, {result, Result}} -> Result
        end,
    Elapsed = erlang:monotonic_time(millisecond) - Started,
    #{received := Received, peak := HandlerPeak} = binary_to_term(Answer),
    SourcePeak = atomics:get(Peaks, ?SOURCE),
    CallerPeak = atomics:get(Peaks, ?CALLER),
    ct:pal("peak octets: source ~b, caller ~b, handler ~b, in ~b ms", [
        SourcePeak, CallerPeak, HandlerPeak, Elapsed
    ]),
    Text = <<"text/plain">>,
    [Title, One, {file, Info, Copy}, Two] = Received,
    ?assertEqual({field, #{name => <<"title">>, content_type => Text}, <<"Report">>}, Title),
    ?assertEqual({field, #{name => <<"tag">>, content_type => Text}, <<"one">>}, One),
    ?assertEqual({field, #{name => <<"tag">>, content_type => Text}, <<"two">>}, Two),
    ?assertEqual(
        #{
            name => <<"report">>,
            filename => <<"large.bin">>,
            content_type => <<"application/pdf">>
        },
        Info
    ),
    ?assert(same_octets(Path, Copy)),
    ?assert(SourcePeak >= ?CHUNK),
    ?assert(SourcePeak < proplists:get_value(source_bound, Config, ?MEMORY_BOUND)),
    ?assert(CallerPeak > 0),
    ?assert(CallerPeak < ?MEMORY_BOUND),
    ?assert(HandlerPeak > 0),
    ?assert(HandlerPeak < proplists:get_value(handler_bound, Config, ?MEMORY_BOUND)).

%%%-----------------------------------------------------------------------------
%%% HANDLER
%%%-----------------------------------------------------------------------------
-spec init(state()) -> {ok, state()}.
init(State) ->
    {ok, State}.

-spec handle_request(nhttp_lib:request(), state()) -> nhttp_handler:request_result(state()).
handle_request(#{headers := Headers} = Req, #{multipart := Opts, dir := Dir} = State) ->
    Observer = list_to_pid(binary_to_list(nhttp_headers:get(<<"x-observer">>, Headers))),
    Observer ! {form, self(), started},
    case nhttp_req_multipart:new(Req, Opts) of
        {ok, Reader} ->
            {accept_body, #upload{observer = Observer, reader = Reader, dir = Dir}, State};
        {error, Error} ->
            {reply, #{status => nhttp_req_multipart:status(Error), headers => []}, State}
    end.

-spec handle_request_body(nhttp_handler:body_event(), #upload{}, state()) ->
    nhttp_handler:request_result(state()).
handle_request_body(Event, Upload0, State) ->
    #upload{observer = Observer, reader = Reader} = Upload = sample(Event, Upload0),
    case nhttp_req_multipart:feed(Event, Reader) of
        {ok, Events, Reader1} ->
            next(Event, lists:foldl(fun store/2, Upload#upload{reader = Reader1}, Events), State);
        {error, Error} ->
            ok = close_part(Upload#upload.part),
            Observer ! {form, self(), {failed, Error}},
            case nhttp_req_multipart:status(Error) of
                none -> {abort, Error, State};
                Status -> {reply, #{status => Status, headers => []}, State}
            end
    end.

-spec next(nhttp_handler:body_event(), #upload{}, state()) ->
    nhttp_handler:request_result(state()).
next({data, _Chunk}, Upload, State) ->
    {accept_body, Upload, State};
next({fin, _Trailers}, #upload{part = none} = Upload, State) ->
    #upload{observer = Observer, received = Received, peak = Peak} = Upload,
    Observer ! {form, self(), complete},
    Answer = term_to_binary(#{received => lists:reverse(Received), peak => Peak}),
    {reply, #{status => 200, headers => [], body => Answer}, State}.

-spec store(nhttp_req_multipart:event(), #upload{}) -> #upload{}.
store({headers, Headers}, #upload{part = none, dir = Dir} = Upload) ->
    case nhttp_form_data:part(Headers) of
        {ok, #{filename := _} = Info} ->
            Name = integer_to_list(erlang:unique_integer([positive])),
            Path = filename:join(Dir, Name),
            {ok, Fd} = file:open(Path, [write, exclusive, raw, binary]),
            Upload#upload{part = {file, Info, Path, Fd}};
        {ok, Info} ->
            Upload#upload{part = {field, Info, []}}
    end;
store({body, Octets}, #upload{part = {file, _Info, _Path, Fd}} = Upload) ->
    ok = file:write(Fd, Octets),
    Upload;
store({body, Octets}, #upload{part = {field, Info, Value}} = Upload) ->
    Upload#upload{part = {field, Info, [Value | binary:copy(Octets)]}};
store(end_of_part, #upload{part = Part, received = Received} = Upload) ->
    ok = close_part(Part),
    Upload#upload.observer ! {form, self(), end_of_part},
    Upload#upload{part = none, received = [received_part(Part) | Received]};
store(done, #upload{part = none} = Upload) ->
    Upload.

-spec received_part(open_part()) -> received().
received_part({field, Info, Value}) -> {field, Info, iolist_to_binary(Value)};
received_part({file, Info, Path, _Fd}) -> {file, Info, Path}.

-spec close_part(open_part()) -> ok.
close_part({file, _Info, _Path, Fd}) -> ok = file:close(Fd);
close_part({field, _Info, _Value}) -> ok;
close_part(none) -> ok.

-doc """
Record the octets that the handler process holds with the chunk in hand, one
time for each 65536 octets of the body.
""".
-spec sample(nhttp_handler:body_event(), #upload{}) -> #upload{}.
sample({data, Chunk}, #upload{unsampled = Unsampled, peak = Peak} = Upload) ->
    case Unsampled + byte_size(Chunk) of
        Octets when Octets >= ?SAMPLE_OCTETS ->
            Upload#upload{unsampled = 0, peak = max(Peak, held(self()))};
        Octets ->
            Upload#upload{unsampled = Octets}
    end;
sample(_Event, Upload) ->
    Upload.

%%%-----------------------------------------------------------------------------
%%% SERVER AND CLIENT
%%%-----------------------------------------------------------------------------
-spec start_oneshot(nhttp_lib:version(), [tuple()]) -> [tuple()].
start_oneshot(Version, Config) ->
    {Server, Port} = start_server(Version, Config),
    Opts = #{via => oneshot, versions => [Version], tls => tls()},
    [{server, Server}, {port, Port}, {request_opts, Opts} | Config].

-spec start_pool(atom(), nhttp_lib:version(), [tuple()]) -> [tuple()].
start_pool(Pool, Version, Config) ->
    {Server, Port} = start_server(Version, Config),
    {ok, Sup} = nhttpc:start_link(Pool, #{
        host => <<"127.0.0.1">>,
        port => Port,
        size => 1,
        max_overflow => 0,
        versions => [Version],
        tls => tls()
    }),
    unlink(Sup),
    ok = nhttpc_pool:wait_ready(Pool, ?WAIT_MS),
    Opts = #{via => {pool, Pool}},
    [{server, Server}, {port, Port}, {pool, Pool}, {request_opts, Opts} | Config].

-spec start_server(nhttp_lib:version(), [tuple()]) -> {pid(), inet:port_number()}.
start_server(Version, Config) ->
    {ok, Multipart} = nhttp_req_multipart:opts(#{}),
    {ok, Server} = nhttp:start_link(#{
        port => 0,
        handler => ?MODULE,
        handler_args => #{multipart => Multipart, dir => received_dir(Config)},
        versions => [Version],
        max_body_size => ?MAX_BODY,
        tls => #{certfile => conf("server.pem"), keyfile => conf("server.key")}
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    {Server, Port}.

-spec tls() -> nhttpc:tls_opts().
tls() ->
    #{cacertfile => conf("ca.pem")}.

-spec conf(file:filename()) -> file:filename().
conf(Name) ->
    filename:join([code:lib_dir(nhttpc), "test", "conf", Name]).

-spec post([tuple()], binary(), nhttpc_stream_send:body(), pid()) ->
    {ok, nhttp_lib:response()} | {error, nhttpc:error()}.
post(Config, ContentType, Body, Observer) ->
    Port = integer_to_binary(proplists:get_value(port, Config)),
    Opts = proplists:get_value(request_opts, Config),
    nhttpc:post(<<"https://127.0.0.1:", Port/binary, "/form">>, Body, Opts#{
        headers => [
            {<<"content-type">>, ContentType},
            {<<"x-observer">>, list_to_binary(pid_to_list(Observer))}
        ],
        timeouts => #{request => ?REQUEST_TIMEOUT_MS}
    }).

-spec received(binary()) -> [received()].
received(Answer) ->
    #{received := Received} = binary_to_term(Answer),
    Received.

-doc "The first event after `started`, or the exit of the handler process.".
-spec last_event(pid()) ->
    end_of_part | complete | {failed, nhttp_req_multipart:error()} | {down, term()}.
last_event(Handler) ->
    MRef = monitor(process, Handler),
    receive
        {form, Handler, Event} -> Event;
        {'DOWN', MRef, process, Handler, Reason} -> {down, Reason}
    after ?WAIT_MS -> ct:fail("the body never ended")
    end.

%%%-----------------------------------------------------------------------------
%%% SOURCES
%%%-----------------------------------------------------------------------------
-doc "The iterator, with `Change` called after chunk `N` and before the next one.".
-spec after_chunks(pos_integer(), fun(() -> ok), nhttpc:iterator()) -> nhttpc:iterator().
after_chunks(0, Change, Iterator) ->
    fun() ->
        ok = Change(),
        Iterator()
    end;
after_chunks(N, Change, Iterator) ->
    fun() ->
        {ok, Chunk, Next} = Iterator(),
        {ok, Chunk, after_chunks(N - 1, Change, Next)}
    end.

-doc """
The iterator, with the octets that its process and the caller of the request
hold recorded after each chunk.
""".
-spec sampled(nhttpc:iterator(), pid(), atomics:atomics_ref()) -> nhttpc:iterator().
sampled(Iterator, Caller, Peaks) ->
    fun() ->
        Result = Iterator(),
        ok = record(Peaks, ?SOURCE, held(self())),
        ok = record(Peaks, ?CALLER, held(Caller)),
        case Result of
            {ok, Chunk, Next} -> {ok, Chunk, sampled(Next, Caller, Peaks)};
            Last -> Last
        end
    end.

-spec record(atomics:atomics_ref(), pos_integer(), non_neg_integer()) -> ok.
record(Peaks, Slot, Octets) ->
    atomics:put(Peaks, Slot, max(Octets, atomics:get(Peaks, Slot))).

-doc "The heap of a process after a collection, and the binaries that it refers to.".
-spec held(pid()) -> non_neg_integer().
held(Pid) ->
    true = erlang:garbage_collect(Pid),
    {memory, Heap} = erlang:process_info(Pid, memory),
    {binary, Bins} = erlang:process_info(Pid, binary),
    Sizes = #{Id => Size || {Id, Size, _RefCount} <- Bins},
    Heap + lists:sum(maps:values(Sizes)).

%%%-----------------------------------------------------------------------------
%%% FILES
%%%-----------------------------------------------------------------------------
-spec path([tuple()], string()) -> file:filename().
path(Config, Name) ->
    filename:join(proplists:get_value(priv_dir, Config), Name).

-spec received_dir([tuple()]) -> file:filename().
received_dir(Config) ->
    path(Config, "received").

-spec write_random(file:filename(), non_neg_integer()) -> ok.
write_random(Path, Size) ->
    file:write_file(Path, crypto:strong_rand_bytes(Size)).

-spec same_octets(file:filename(), file:filename()) -> boolean().
same_octets(PathA, PathB) ->
    {ok, A} = file:open(PathA, [read, raw, binary]),
    {ok, B} = file:open(PathB, [read, raw, binary]),
    Same = same_chunks(A, B),
    ok = file:close(A),
    ok = file:close(B),
    Same.

-spec same_chunks(file:io_device(), file:io_device()) -> boolean().
same_chunks(A, B) ->
    case {file:read(A, ?COMPARE_CHUNK), file:read(B, ?COMPARE_CHUNK)} of
        {eof, eof} -> true;
        {{ok, Chunk}, {ok, Chunk}} -> same_chunks(A, B);
        {_ChunkA, _ChunkB} -> false
    end.
