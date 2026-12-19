-module(nhttpc_pool_upload_SUITE).

-moduledoc """
A `{stream, Source}` request body on a pooled HTTP/2 connection and on a
connection from `nhttpc:open/2`, for `nhttpc:request/2` and
`nhttpc:stream/2`, against `nhttpc_h2_script_peer`. The `h3` group runs
`nhttpc:request/2` on HTTP/3 against `nhttp` and `nhttpc_h3_raw_peer`.
""".

-include_lib("stdlib/include/assert.hrl").

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CT
%%%-----------------------------------------------------------------------------
-export([
    all/0,
    groups/0,
    init_per_suite/1,
    end_per_suite/1,
    suite/0
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - REQUEST
%%%-----------------------------------------------------------------------------
-export([
    body_from_iterator_uploads_on_a_pool/1,
    chunk_above_the_piece_size_is_split/1,
    file_source_uploads_on_a_pool/1,
    hundred_thousand_chunks_keep_the_connection_heap_bounded/1,
    request_gets_the_response_and_the_peer_gets_each_chunk/1,
    request_on_an_open_connection/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - FLOW
%%%-----------------------------------------------------------------------------
-export([
    full_send_queue_holds_a_piece/1,
    sleeping_iterator_does_not_delay_a_second_request/1,
    uncredited_stream_stops_the_iterator/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - STREAM
%%%-----------------------------------------------------------------------------
-export([
    cancel_stops_the_iterator/1,
    connection_exit_stops_the_iterator/1,
    owner_exit_stops_the_iterator/1,
    request_timeout_stops_the_iterator/1,
    response_before_the_end_of_the_body_keeps_the_iterator/1,
    stream_gets_data_before_the_iterator_ends/1,
    stream_on_an_open_connection/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - ERRORS
%%%-----------------------------------------------------------------------------
-export([
    iterator_crash_resets_the_stream/1,
    iterator_error_ends_a_stream_with_an_error_event/1,
    iterator_error_resets_the_stream/1,
    redirect_is_not_followed/1,
    refused_stream_does_not_start_the_iterator_twice/1,
    retry_does_not_call_the_iterator_again/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - REJECT
%%%-----------------------------------------------------------------------------
-export([
    invalid_body_on_a_connection_is_rejected/1,
    invalid_body_on_a_pool_is_rejected/1,
    invalid_body_on_an_http1_pool_is_rejected/1,
    invalid_stream_source_is_rejected/1,
    iterator_on_an_http1_connection_is_rejected/1,
    iterator_on_an_http1_pool_is_rejected/1,
    missing_file_is_a_body_error/1,
    oneshot_stream_rejects_a_body_that_is_not_iodata/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - EARLY RESPONSE
%%%-----------------------------------------------------------------------------
-export([
    iodata_body_outlives_its_response/1,
    source_body_outlives_its_response/1,
    body_outlives_its_response_on_an_open_connection/1,
    reset_after_the_response_stops_the_iterator/1,
    deadline_resets_a_body_that_outlives_its_response/1,
    idle_check_waits_for_a_body_that_outlives_its_response/1,
    goaway_waits_for_a_body_that_outlives_its_response/1,
    source_failure_after_the_response_is_logged/1,
    source_failure_before_the_response_is_not_logged/1,
    source_failure_on_a_closed_socket_is_logged/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - DRAINING EXIT
%%%-----------------------------------------------------------------------------
-export([
    draining_exit_pings_after_the_end_of_a_source/1,
    draining_exit_pings_after_the_reset_of_a_failed_source/1,
    draining_exit_pings_after_a_late_response/1,
    draining_exit_pings_on_an_idle_connection/1,
    draining_exit_pings_after_the_last_stream_of_a_connection/1,
    draining_exit_stops_waiting_for_a_silent_peer/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - HTTP/3
%%%-----------------------------------------------------------------------------
-export([
    h3_body_above_the_limit_gets_413/1,
    h3_connection_exit_stops_the_iterator/1,
    h3_file_source_arrives_with_its_length/1,
    h3_iterator_error_resets_the_stream/1,
    h3_iterator_without_size_arrives_intact/1,
    h3_owner_exit_stops_the_iterator/1,
    h3_request_timeout_stops_the_iterator/1,
    h3_response_before_the_end_keeps_sending/1,
    h3_source_failure_after_the_response_is_logged/1,
    h3_second_request_while_an_upload_waits/1,
    h3_small_window_stops_the_iterator/1,
    h3_stream_with_a_source_is_refused/1
]).

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(WAIT_MS, 5000).
-define(POLL_MS, 20).
-define(QUIET_MS, 200).
-define(STOP_SETTLE_MS, 100).
-define(CHUNKS, 100000).
-define(CHUNK_SIZE, 85).
-define(HEAP_BOUND_WORDS, 262144).
-define(HEAP_SAMPLE_MS, 2).
-define(LONG_TIMEOUT_MS, 120000).
-define(SHORT_TIMEOUT_MS, 300).
-define(SMALL_WINDOW, 1000).
-define(STALL_CHUNK, 100).
-define(PIECE, 16384).
-define(LARGE_CHUNK, 100000).
-define(FILE_SIZE, 200000).
-define(SECOND_REQUEST_MS, 1000).
-define(H3_WAIT_MS, 15000).
-define(H3_FILE_SIZE, 16777216).
-define(H3_BODY_LIMIT, 33554432).
-define(H3_LIMIT, 1048576).
-define(H3_OVER_LIMIT, 2097152).
-define(H3_EARLY_PIECES, 64).
-define(H3_REQUEST_CANCELLED, 16#010c).
-define(PATTERN_PERIOD, 251).
-define(H2_WINDOW, 65535).
%% An iodata body above the window and under the send queue bound.
-define(EARLY_IODATA, 120000).
-define(EARLY_PIECES, 64).
-define(EARLY_DEADLINE_MS, 1000).
-define(EARLY_IDLE_MS, 200).
%% The idle check of a connection runs every 5000 ms at least.
-define(EARLY_IDLE_WAIT_MS, 6000).
%% The longest wait of a draining connection for the ACK of its PING.
-define(EXIT_BARRIER_MS, 5000).

%%%-----------------------------------------------------------------------------
%%% CT CALLBACKS
%%%-----------------------------------------------------------------------------

suite() ->
    [{timetrap, {minutes, 3}}].

all() ->
    [
        {group, request},
        {group, flow},
        {group, stream},
        {group, errors},
        {group, reject},
        {group, early_response},
        {group, draining_exit},
        {group, h3}
    ].

groups() ->
    [
        {request, [], [
            request_gets_the_response_and_the_peer_gets_each_chunk,
            body_from_iterator_uploads_on_a_pool,
            request_on_an_open_connection,
            chunk_above_the_piece_size_is_split,
            file_source_uploads_on_a_pool,
            hundred_thousand_chunks_keep_the_connection_heap_bounded
        ]},
        {flow, [], [
            uncredited_stream_stops_the_iterator,
            sleeping_iterator_does_not_delay_a_second_request,
            full_send_queue_holds_a_piece
        ]},
        {stream, [], [
            stream_gets_data_before_the_iterator_ends,
            stream_on_an_open_connection,
            cancel_stops_the_iterator,
            owner_exit_stops_the_iterator,
            response_before_the_end_of_the_body_keeps_the_iterator,
            connection_exit_stops_the_iterator,
            request_timeout_stops_the_iterator
        ]},
        {errors, [], [
            iterator_error_resets_the_stream,
            iterator_error_ends_a_stream_with_an_error_event,
            iterator_crash_resets_the_stream,
            retry_does_not_call_the_iterator_again,
            redirect_is_not_followed,
            refused_stream_does_not_start_the_iterator_twice
        ]},
        {reject, [], [
            iterator_on_an_http1_pool_is_rejected,
            iterator_on_an_http1_connection_is_rejected,
            invalid_stream_source_is_rejected,
            missing_file_is_a_body_error,
            invalid_body_on_a_pool_is_rejected,
            invalid_body_on_a_connection_is_rejected,
            invalid_body_on_an_http1_pool_is_rejected,
            oneshot_stream_rejects_a_body_that_is_not_iodata
        ]},
        {early_response, [], [
            iodata_body_outlives_its_response,
            source_body_outlives_its_response,
            body_outlives_its_response_on_an_open_connection,
            reset_after_the_response_stops_the_iterator,
            deadline_resets_a_body_that_outlives_its_response,
            idle_check_waits_for_a_body_that_outlives_its_response,
            goaway_waits_for_a_body_that_outlives_its_response,
            source_failure_after_the_response_is_logged,
            source_failure_before_the_response_is_not_logged,
            source_failure_on_a_closed_socket_is_logged
        ]},
        {draining_exit, [parallel], [
            draining_exit_pings_after_the_end_of_a_source,
            draining_exit_pings_after_the_reset_of_a_failed_source,
            draining_exit_pings_after_a_late_response,
            draining_exit_pings_on_an_idle_connection,
            draining_exit_pings_after_the_last_stream_of_a_connection,
            draining_exit_stops_waiting_for_a_silent_peer
        ]},
        {h3, [], [
            h3_file_source_arrives_with_its_length,
            h3_iterator_without_size_arrives_intact,
            h3_small_window_stops_the_iterator,
            h3_second_request_while_an_upload_waits,
            h3_iterator_error_resets_the_stream,
            h3_body_above_the_limit_gets_413,
            h3_owner_exit_stops_the_iterator,
            h3_request_timeout_stops_the_iterator,
            h3_connection_exit_stops_the_iterator,
            h3_response_before_the_end_keeps_sending,
            h3_source_failure_after_the_response_is_logged,
            h3_stream_with_a_source_is_refused
        ]}
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started([ssl, telemetry, nhttpc]),
    ConfDir = filename:join([code:lib_dir(nhttpc), "test", "conf"]),
    CertFile = filename:join(ConfDir, "server.pem"),
    KeyFile = filename:join(ConfDir, "server.key"),
    case filelib:is_file(CertFile) andalso filelib:is_file(KeyFile) of
        true -> [{certfile, CertFile}, {keyfile, KeyFile} | Config];
        false -> {skip, "TLS certificates not available"}
    end.

end_per_suite(_Config) ->
    ok.

%%%-----------------------------------------------------------------------------
%%% REQUEST
%%%-----------------------------------------------------------------------------

request_gets_the_response_and_the_peer_gets_each_chunk(Config) ->
    {Peer, Sup, Conn} = start(pu_request, Config, #{}),
    Body = {stream, chunks([<<"one">>, <<"two">>, <<"three">>])},
    ?assertMatch(
        {ok, #{status := 200, body := <<"onetwothree">>}},
        nhttpc:request(post(<<"/mirror">>, Body), #{via => {pool, pu_request}})
    ),
    Id = stream_id(Conn, 1),
    #{data_octets := Octets, data_frames := Frames} = peer_stats(Conn),
    ?assertEqual(11, Octets),
    ?assertEqual(4, maps:get(Id, Frames)),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(get_request(<<"/body/10">>), #{via => {pool, pu_request}})
    ),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

body_from_iterator_uploads_on_a_pool(Config) ->
    {Peer, Sup, _Conn} = start(pu_body_from, Config, #{}),
    Iterator = chunks([<<"alpha">>, [<<"be">>, "ta"]]),
    ?assertMatch(
        {ok, #{status := 200, body := <<"alphabeta">>}},
        nhttpc:request(post(<<"/mirror">>, <<>>), #{
            via => {pool, pu_body_from}, body_from => {iter, Iterator}
        })
    ),
    stop(Peer, Sup).

request_on_an_open_connection(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http2], tls => #{verify => verify_none}
    }),
    Body = {stream, chunks([<<"one">>, <<"two">>])},
    ?assertMatch(
        {ok, #{status := 200, body := <<"onetwo">>}},
        nhttpc:request(post(<<"/mirror">>, Body), #{via => {conn, Connection}})
    ),
    ok = nhttpc:close(Connection),
    nhttpc_h2_script_peer:stop(Peer),
    ok.

chunk_above_the_piece_size_is_split(Config) ->
    {Peer, Sup, Conn} = start(pu_split, Config, #{}),
    Body = {stream, chunks([binary:copy(<<$l>>, ?LARGE_CHUNK)])},
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/body/0">>, Body), #{via => {pool, pu_split}})
    ),
    #{data_octets := Octets, max_data_frame := MaxFrame} = peer_stats(Conn),
    ?assertEqual(?LARGE_CHUNK, Octets),
    ?assert(MaxFrame =< ?PIECE),
    stop(Peer, Sup).

file_source_uploads_on_a_pool(Config) ->
    {Peer, Sup, Conn} = start(pu_file, Config, #{}),
    Path = filename:join(proplists:get_value(priv_dir, Config), "upload.bin"),
    ok = file:write_file(Path, binary:copy(<<$f>>, ?FILE_SIZE)),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/body/0">>, {stream, {file, Path}}), #{via => {pool, pu_file}})
    ),
    ?assertEqual(?FILE_SIZE, maps:get(data_octets, peer_stats(Conn))),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/body/0">>, <<>>), #{
            via => {pool, pu_file}, body_from => {file, Path}
        })
    ),
    ?assertEqual(2 * ?FILE_SIZE, maps:get(data_octets, peer_stats(Conn))),
    stop(Peer, Sup).

hundred_thousand_chunks_keep_the_connection_heap_bounded(Config) ->
    {Peer, Sup, Conn} = start(pu_chunks, Config, #{}),
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_chunks)),
    Sampler = start_heap_sampler(ConnPid),
    Body = {stream, repeat(?CHUNKS, binary:copy(<<$c>>, ?CHUNK_SIZE))},
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/body/0">>, Body), #{
            via => {pool, pu_chunks}, timeouts => #{request => ?LONG_TIMEOUT_MS}
        })
    ),
    MaxHeap = stop_heap_sampler(Sampler),
    #{data_octets := Octets} = peer_stats(Conn),
    ct:pal("octets ~p, largest connection heap ~p words", [Octets, MaxHeap]),
    ?assertEqual(?CHUNKS * ?CHUNK_SIZE, Octets),
    ?assert(MaxHeap < ?HEAP_BOUND_WORDS),
    stop(Peer, Sup).

%%%-----------------------------------------------------------------------------
%%% FLOW
%%%-----------------------------------------------------------------------------

%% The peer gives each stream a window of ?SMALL_WINDOW octets and no
%% credit. The iterator is called for the octets of the window and for
%% one chunk more, which waits in the send queue of the codec.
uncredited_stream_stops_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_uncredited, Config, #{
        settings => #{initial_window_size => ?SMALL_WINDOW}, credit => never
    }),
    Via = #{via => {pool, pu_uncredited}},
    Calls = counters:new(1, []),
    Chunk = binary:copy(<<$s>>, ?STALL_CHUNK),
    {Uploader, _MRef} = async(fun() ->
        nhttpc:request(post(<<"/body/0">>, {stream, counted(Calls, Chunk)}), Via)
    end),
    Id = stream_id(Conn, 1),
    ok = wait_until(fun() -> maps:get(data_octets, peer_stats(Conn)) =:= ?SMALL_WINDOW end),
    timer:sleep(?QUIET_MS),
    Bound = ?SMALL_WINDOW div ?STALL_CHUNK + 1,
    ?assertEqual(Bound, counters:get(Calls, 1)),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/body/0">>, binary:copy(<<$b>>, ?SMALL_WINDOW div 2)), Via)
    ),
    ?assertEqual(Bound, counters:get(Calls, 1)),
    ?assertEqual(?SMALL_WINDOW, maps:get(Id, sent_by_client(Conn))),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    exit(Uploader, kill),
    ok = wait_reset(Conn, Id),
    stop(Peer, Sup).

sleeping_iterator_does_not_delay_a_second_request(Config) ->
    {Peer, Sup, Conn} = start(pu_sleeping, Config, #{}),
    Via = #{via => {pool, pu_sleeping}},
    Test = self(),
    Body = {stream, chunks_then([<<"first">>], gate(Test, fin))},
    {Uploader, MRef} = async(fun() -> nhttpc:request(post(<<"/mirror">>, Body), Via) end),
    Feeder = gate_reached(),
    Started = erlang:monotonic_time(millisecond),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assert(erlang:monotonic_time(millisecond) - Started < ?SECOND_REQUEST_MS),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    Feeder ! go,
    ?assertMatch({ok, #{status := 200, body := <<"first">>}}, async_result(Uploader, MRef)),
    stop(Peer, Sup).

%% One stream can wait in the send queue. The second upload gets no entry,
%% so the connection holds its piece and offers it again when the queue
%% has room.
full_send_queue_holds_a_piece(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{
        settings => #{initial_window_size => ?STALL_CHUNK}, credit => never
    }),
    Sup = start_pool(pu_held, Port, #{max_queued_streams => 1}),
    {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    Via = #{via => {pool, pu_held}},
    Chunk = binary:copy(<<$h>>, ?STALL_CHUNK),
    Upload = fun() ->
        nhttpc:request(post(<<"/body/0">>, {stream, repeat(3, Chunk)}), Via)
    end,
    {First, FirstMRef} = async(Upload),
    FirstId = stream_id(Conn, 1),
    ok = wait_until(fun() -> maps:get(FirstId, sent_by_client(Conn), 0) =:= ?STALL_CHUNK end),
    {Second, SecondMRef} = async(Upload),
    _SecondId = stream_id(Conn, 2),
    timer:sleep(?QUIET_MS),
    ?assertEqual(?STALL_CHUNK, maps:get(data_octets, peer_stats(Conn))),
    ok = nhttpc_h2_script_peer:command(Conn, {credit, eager}),
    ?assertMatch({ok, #{status := 200}}, async_result(First, FirstMRef)),
    ?assertMatch({ok, #{status := 200}}, async_result(Second, SecondMRef)),
    ?assertEqual(6 * ?STALL_CHUNK, maps:get(data_octets, peer_stats(Conn))),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

%%%-----------------------------------------------------------------------------
%%% STREAM
%%%-----------------------------------------------------------------------------

stream_gets_data_before_the_iterator_ends(Config) ->
    {Peer, Sup, _Conn} = start(pu_duplex, Config, #{}),
    Test = self(),
    Body = {stream, chunks_then([<<"ping">>], gate(Test, {ok, <<"pong">>, chunks([])}))},
    {ok, H} = nhttpc:stream(post(<<"/mirror">>, Body), #{via => {pool, pu_duplex}}),
    ?assertMatch({headers, 200, _}, event(H)),
    ?assertEqual({data, <<"ping">>, more}, event(H)),
    Feeder = gate_reached(),
    ?assertEqual(quiet, quiet(H)),
    Feeder ! go,
    ?assertEqual({data, <<"pong">>, more}, event(H)),
    ?assertEqual({done, normal}, event(H)),
    ?assertEqual(quiet, quiet(H)),
    stop(Peer, Sup).

stream_on_an_open_connection(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http2], tls => #{verify => verify_none}
    }),
    Body = {stream, chunks([<<"ping">>])},
    {ok, H} = nhttpc:stream(post(<<"/mirror">>, Body), #{via => {conn, Connection}}),
    ?assertMatch({headers, 200, _}, event(H)),
    ?assertEqual({data, <<"ping">>, more}, event(H)),
    ?assertEqual({done, normal}, event(H)),
    ok = nhttpc:close(Connection),
    nhttpc_h2_script_peer:stop(Peer),
    ok.

cancel_stops_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_cancel, Config, #{}),
    Via = #{via => {pool, pu_cancel}},
    {ok, H} = nhttpc:stream(post(<<"/manual">>, {stream, gate(self(), fin)}), Via),
    Id = stream_id(Conn, 1),
    FeederMRef = monitor(process, gate_reached()),
    ok = nhttpc:cancel(H),
    ok = down(FeederMRef),
    ok = wait_reset(Conn, Id),
    ?assertEqual(cancel, maps:get(Id, maps:get(resets, peer_stats(Conn)))),
    ?assertEqual(quiet, quiet(H)),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

owner_exit_stops_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_owner_exit, Config, #{}),
    Via = #{via => {pool, pu_owner_exit}},
    Test = self(),
    Owner = spawn(fun() ->
        Test ! {opened, self(), nhttpc:stream(post(<<"/manual">>, {stream, gate(Test, fin)}), Via)},
        receive
            stop -> ok
        end
    end),
    receive
        {opened, Owner, {ok, _H}} -> ok
    after ?WAIT_MS -> ct:fail("the stream never opened")
    end,
    Id = stream_id(Conn, 1),
    FeederMRef = monitor(process, gate_reached()),
    Owner ! stop,
    ok = down(FeederMRef),
    ok = wait_reset(Conn, Id),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

response_before_the_end_of_the_body_keeps_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_early, Config, #{}),
    Via = #{via => {pool, pu_early}},
    Slots = pin_slot(pu_early),
    {ok, H} = nhttpc:stream(post(<<"/manual">>, {stream, gate(self(), fin)}), Via),
    Id = stream_id(Conn, 1),
    Feeder = gate_reached(),
    FeederMRef = monitor(process, Feeder),
    ok = nhttpc_h2_script_peer:command(Conn, {headers, Id, [{<<":status">>, <<"200">>}], fin}),
    ?assertMatch({headers, 200, _}, event(H)),
    ?assertEqual({done, normal}, event(H)),
    ?assertEqual(quiet, quiet(H)),
    ?assert(is_process_alive(Feeder)),
    Feeder ! go,
    ok = down(FeederMRef),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{}, maps:get(resets, peer_stats(Conn))),
    ok = assert_only_pin(Slots),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

connection_exit_stops_the_iterator(Config) ->
    {Peer, Sup, _Conn} = start(pu_conn_exit, Config, #{}),
    Via = #{via => {pool, pu_conn_exit}},
    {ok, H} = nhttpc:stream(post(<<"/manual">>, {stream, gate(self(), fin)}), Via),
    FeederMRef = monitor(process, gate_reached()),
    exit(nhttpc_handle:pid(H), kill),
    ?assertEqual({error, {connect_error, closed}}, event(H)),
    ok = down(FeederMRef),
    stop(Peer, Sup).

request_timeout_stops_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_timeout, Config, #{}),
    {ok, H} = nhttpc:stream(post(<<"/manual">>, {stream, gate(self(), fin)}), #{
        via => {pool, pu_timeout}, timeouts => #{request => ?SHORT_TIMEOUT_MS}
    }),
    Id = stream_id(Conn, 1),
    FeederMRef = monitor(process, gate_reached()),
    ?assertEqual({error, {timeout, request}}, event(H)),
    ok = down(FeederMRef),
    ok = wait_reset(Conn, Id),
    stop(Peer, Sup).

%%%-----------------------------------------------------------------------------
%%% ERRORS
%%%-----------------------------------------------------------------------------

iterator_error_resets_the_stream(Config) ->
    {Peer, Sup, Conn} = start(pu_error, Config, #{}),
    Via = #{via => {pool, pu_error}},
    Body = {stream, chunks_then([<<"part">>], fun() -> {error, boom} end)},
    ?assertEqual(
        {error, {body_error, {iterator, boom}}},
        nhttpc:request(post(<<"/manual">>, Body), Via)
    ),
    Id = stream_id(Conn, 1),
    ok = wait_reset(Conn, Id),
    ?assertEqual(cancel, maps:get(Id, maps:get(resets, peer_stats(Conn)))),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

iterator_error_ends_a_stream_with_an_error_event(Config) ->
    {Peer, Sup, Conn} = start(pu_error_event, Config, #{}),
    Via = #{via => {pool, pu_error_event}},
    Body = {stream, fun() -> {error, boom} end},
    {ok, H} = nhttpc:stream(post(<<"/manual">>, Body), Via),
    ?assertEqual({error, {body_error, {iterator, boom}}}, event(H)),
    ?assertEqual(quiet, quiet(H)),
    ok = wait_reset(Conn, stream_id(Conn, 1)),
    stop(Peer, Sup).

iterator_crash_resets_the_stream(Config) ->
    {Peer, Sup, Conn} = start(pu_crash, Config, #{}),
    Via = #{via => {pool, pu_crash}},
    Body = {stream, fun() -> exit(iterator_crashed) end},
    ?assertMatch(
        {error, {body_error, {iterator, _}}},
        nhttpc:request(post(<<"/manual">>, Body), Via)
    ),
    ok = wait_reset(Conn, stream_id(Conn, 1)),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

retry_does_not_call_the_iterator_again(Config) ->
    {Peer, Sup, Conn} = start(pu_retry, Config, #{}),
    Calls = counters:new(1, []),
    Body = {stream, counted_chunks(Calls, [<<"once">>])},
    Retry = #{max_attempts => 3, base_delay => 0, should_retry => fun(_, _, _) -> true end},
    ?assertEqual(
        {error, {stream_error, {protocol, {h2, internal_error}}}},
        nhttpc:request(post(<<"/reset/internal_error">>, Body), #{
            via => {pool, pu_retry}, retry => Retry
        })
    ),
    timer:sleep(?QUIET_MS),
    ?assertEqual(1, maps:get(requests, peer_stats(Conn))),
    ?assertEqual(2, counters:get(Calls, 1)),
    stop(Peer, Sup).

redirect_is_not_followed(Config) ->
    {Peer, Sup, Conn} = start(pu_redirect, Config, #{}),
    Via = #{via => {pool, pu_redirect}},
    Calls = counters:new(1, []),
    Body = {stream, counted_chunks(Calls, [<<"once">>])},
    {Uploader, MRef} = async(fun() -> nhttpc:request(post(<<"/manual">>, Body), Via) end),
    Id = stream_id(Conn, 1),
    ok = wait_until(fun() -> maps:get(Id, maps:get(data_frames, peer_stats(Conn)), 0) =:= 2 end),
    Redirect = [{<<":status">>, <<"307">>}, {<<"location">>, <<"/body/5">>}],
    ok = nhttpc_h2_script_peer:command(Conn, {headers, Id, Redirect, fin}),
    ?assertMatch({ok, #{status := 307}}, async_result(Uploader, MRef)),
    timer:sleep(?QUIET_MS),
    ?assertEqual(1, maps:get(requests, peer_stats(Conn))),
    ?assertEqual(2, counters:get(Calls, 1)),
    stop(Peer, Sup).

%% The connection takes one stream and refuses the second request before
%% it opens a stream for it. The pool sends that request on a second
%% connection, and its iterator runs there for the first time.
refused_stream_does_not_start_the_iterator_twice(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    Sup = start_pool(pu_refused, Port, #{max_streams_per_connection => 1}),
    {ok, [First]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_refused)),
    ok = sys:suspend(ConnPid),
    Counters = [counters:new(1, []), counters:new(1, [])],
    Uploads = [
        async(fun() ->
            Body = {stream, counted_chunks(Calls, [<<"a">>, <<"b">>])},
            nhttpc:request(post(<<"/mirror">>, Body), #{via => {pool, pu_refused}})
        end)
     || Calls <- Counters
    ],
    ok = wait_until(fun() ->
        {message_queue_len, Queued} = erlang:process_info(ConnPid, message_queue_len),
        Queued >= 2
    end),
    ok = sys:resume(ConnPid),
    Results = [async_result(Pid, MRef) || {Pid, MRef} <- Uploads],
    ?assertMatch(
        [{ok, #{status := 200, body := <<"ab">>}}, {ok, #{status := 200, body := <<"ab">>}}],
        Results
    ),
    {ok, [First, Second | _Replacement]} = nhttpc_h2_script_peer:wait_connections(
        Peer, 2, ?WAIT_MS
    ),
    ?assertEqual(1, maps:get(requests, peer_stats(First))),
    ?assertEqual(1, maps:get(requests, peer_stats(Second))),
    ?assertEqual([3, 3], [counters:get(Calls, 1) || Calls <- Counters]),
    stop(Peer, Sup).

%%%-----------------------------------------------------------------------------
%%% REJECT
%%%-----------------------------------------------------------------------------

iterator_on_an_http1_pool_is_rejected(_Config) ->
    {Server, Sup} = start_http1(pu_h1_server, pu_h1_pool),
    Via = #{via => {pool, pu_h1_pool}},
    [{ConnPid, _Info}] = pool_members(pu_h1_pool),
    Body = {stream, chunks([<<"one">>])},
    ?assertEqual(
        {error, {invalid_request, stream_body_requires_http2}},
        nhttpc:request(post(<<"/echo">>, Body), Via)
    ),
    ?assertEqual(
        {error, {invalid_request, stream_body_requires_http2}},
        nhttpc:stream(post(<<"/echo">>, Body), Via)
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/echo">>), Via)),
    ?assert(is_process_alive(ConnPid)),
    stop_http1(Server, Sup).

iterator_on_an_http1_connection_is_rejected(_Config) ->
    {ok, Server} = nhttp:start_link(pu_h1_conn_server, #{
        port => 0, handler => nhttp_test_handler, versions => [http1_1]
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http1_1]
    }),
    Via = #{via => {conn, Connection}},
    Body = {stream, chunks([<<"one">>])},
    ?assertEqual(
        {error, {invalid_request, stream_body_requires_http2}},
        nhttpc:request(post(<<"/echo">>, Body), Via)
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/echo">>), Via)),
    ok = nhttpc:close(Connection),
    ok = nhttp:stop(Server).

invalid_stream_source_is_rejected(Config) ->
    {Peer, Sup, Conn} = start(pu_bad_source, Config, #{}),
    Via = #{via => {pool, pu_bad_source}},
    lists:foreach(
        fun(Body) ->
            Req = post(<<"/body/0">>, Body),
            ?assertEqual({error, {invalid_request, invalid_stream_body}}, nhttpc:request(Req, Via)),
            ?assertEqual({error, {invalid_request, invalid_stream_body}}, nhttpc:stream(Req, Via))
        end,
        [{stream, not_a_source}, {stream, fun(_Arity) -> fin end}, {stream, {file, 42}, #{}}]
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    ?assertEqual(1, maps:get(requests, peer_stats(Conn))),
    stop(Peer, Sup).

missing_file_is_a_body_error(Config) ->
    {Peer, Sup, Conn} = start(pu_no_file, Config, #{}),
    Via = #{via => {pool, pu_no_file}},
    Path = filename:join(proplists:get_value(priv_dir, Config), "no_such_file.bin"),
    ?assertMatch(
        {error, {body_error, _}},
        nhttpc:request(post(<<"/body/0">>, {stream, {file, Path}}), Via)
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assertEqual(1, maps:get(requests, peer_stats(Conn))),
    stop(Peer, Sup).

invalid_body_on_a_pool_is_rejected(Config) ->
    {Peer, Sup, Conn} = start(pu_bad_body, Config, #{}),
    Via = #{via => {pool, pu_bad_body}},
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_bad_body)),
    lists:foreach(
        fun(Body) ->
            ?assertEqual(
                {Body, {error, {invalid_request, invalid_body}}},
                {Body, nhttpc:request(post(<<"/body/0">>, Body), Via)}
            )
        end,
        [not_a_body, [<<"improper">> | tail], {unknown, shape}, 42]
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assert(is_process_alive(ConnPid)),
    ?assertEqual([Conn], nhttpc_h2_script_peer:connections(Peer)),
    stop(Peer, Sup).

invalid_body_on_a_connection_is_rejected(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http2], tls => #{verify => verify_none}
    }),
    Via = #{via => {conn, Connection}},
    ConnPid = nhttpc:conn_pid(Connection),
    lists:foreach(
        fun(Body) ->
            ?assertEqual(
                {Body, {error, {invalid_request, invalid_body}}},
                {Body, nhttpc:request(post(<<"/body/0">>, Body), Via)}
            ),
            ok
        end,
        [not_a_body, [<<"improper">> | tail]]
    ),
    lists:foreach(
        fun(Body) ->
            {ok, Ref} = nhttpc:send_request(ConnPid, post(<<"/body/0">>, Body)),
            ?assertEqual(
                {Body, {error, {invalid_request, invalid_body}}},
                {Body, nhttpc:await_response(ConnPid, Ref, ?WAIT_MS)}
            )
        end,
        [not_a_body, [<<"improper">> | tail], {stream, chunks([<<"direct">>])}]
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/body/10">>), Via)),
    ?assert(is_process_alive(ConnPid)),
    ok = nhttpc:close(Connection),
    nhttpc_h2_script_peer:stop(Peer),
    ok.

invalid_body_on_an_http1_pool_is_rejected(_Config) ->
    {Server, Sup} = start_http1(pu_h1_body_server, pu_h1_body_pool),
    Via = #{via => {pool, pu_h1_body_pool}},
    [{ConnPid, _Info}] = pool_members(pu_h1_body_pool),
    lists:foreach(
        fun(Body) ->
            ?assertEqual(
                {Body, {error, {invalid_request, invalid_body}}},
                {Body, nhttpc:request(post(<<"/echo">>, Body), Via)}
            )
        end,
        [not_a_body, [<<"improper">> | tail], {unknown, shape}]
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/echo">>), Via)),
    ?assert(is_process_alive(ConnPid)),
    stop_http1(Server, Sup).

%% No server listens here. The reject comes before a connection opens.
oneshot_stream_rejects_a_body_that_is_not_iodata(_Config) ->
    {ok, Req} = nhttpc:url(post, <<"http://127.0.0.1:1/upload">>),
    ?assertEqual(
        {error, {invalid_request, stream_body_requires_shared_connection}},
        nhttpc:stream(Req#{body => {stream, chunks([<<"one">>])}}, #{})
    ),
    ?assertEqual(
        {error, {invalid_request, stream_body_requires_shared_connection}},
        nhttpc:stream(Req, #{body_from => {iter, chunks([<<"one">>])}})
    ),
    ?assertEqual(
        {error, {invalid_request, invalid_body}},
        nhttpc:stream(Req#{body => not_a_body}, #{})
    ).

%%%-----------------------------------------------------------------------------
%%% EARLY RESPONSE
%%%-----------------------------------------------------------------------------

%% An iodata body that the peer does not credit outlives its response, and
%% the exit of its caller. Its stream keeps the slot until the END_STREAM
%% leaves, and the credit slot ends where it started.
iodata_body_outlives_its_response(Config) ->
    {Peer, Sup, Conn} = start(pu_early_iodata, Config, #{credit => never}),
    Slots = pin_slot(pu_early_iodata),
    {Caller, MRef} = async(fun() ->
        nhttpc:request(post(<<"/early">>, pattern(?EARLY_IODATA)), #{
            via => {pool, pu_early_iodata}
        })
    end),
    ?assertMatch({ok, #{status := 200}}, async_result(Caller, MRef)),
    Id = stream_id(Conn, 1),
    ?assertEqual(2, settled(fun() -> nhttpc_stream_slots:live(Slots) end)),
    ok = nhttpc_h2_script_peer:command(Conn, {credit, eager}),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{Id => ?EARLY_IODATA}, sent_by_client(Conn)),
    ?assertEqual(#{}, maps:get(resets, peer_stats(Conn))),
    ?assertEqual(?H2_WINDOW, settled(fun() -> nhttpc_stream_slots:credit(Slots) end)),
    ok = assert_only_pin(Slots),
    stop(Peer, Sup).

%% `request/2` returns the response at once, and the source still runs to
%% its end.
source_body_outlives_its_response(Config) ->
    {Peer, Sup, Conn} = start(pu_early_source, Config, #{}),
    Slots = pin_slot(pu_early_source),
    Body = {stream, repeat(?EARLY_PIECES, binary:copy(<<$e>>, ?PIECE))},
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/early">>, Body), #{via => {pool, pu_early_source}})
    ),
    Id = stream_id(Conn, 1),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{Id => ?EARLY_PIECES * ?PIECE}, sent_by_client(Conn)),
    ?assertEqual(#{}, maps:get(resets, peer_stats(Conn))),
    ok = assert_only_pin(Slots),
    stop(Peer, Sup).

body_outlives_its_response_on_an_open_connection(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http2], tls => #{verify => verify_none}
    }),
    Body = {stream, repeat(?EARLY_PIECES, binary:copy(<<$e>>, ?PIECE))},
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/early">>, Body), #{via => {conn, Connection}})
    ),
    {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    Id = stream_id(Conn, 1),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{Id => ?EARLY_PIECES * ?PIECE}, sent_by_client(Conn)),
    ?assertEqual(#{}, maps:get(resets, peer_stats(Conn))),
    ok = nhttpc:close(Connection),
    nhttpc_h2_script_peer:stop(Peer),
    ok.

%% RST_STREAM(NO_ERROR) after a complete response stops the source, and the
%% client sends no reset of its own (RFC 9113 Section 8.1).
reset_after_the_response_stops_the_iterator(Config) ->
    {Peer, Sup, Conn} = start(pu_early_reset, Config, #{}),
    Slots = pin_slot(pu_early_reset),
    {ok, H} = nhttpc:stream(post(<<"/manual">>, {stream, gate(self(), fin)}), #{
        via => {pool, pu_early_reset}
    }),
    Id = stream_id(Conn, 1),
    Feeder = gate_reached(),
    FeederMRef = monitor(process, Feeder),
    ok = nhttpc_h2_script_peer:command(Conn, {headers, Id, [{<<":status">>, <<"200">>}], fin}),
    ?assertMatch({headers, 200, _}, event(H)),
    ?assertEqual({done, normal}, event(H)),
    ?assertEqual(quiet, quiet(H)),
    ?assert(is_process_alive(Feeder)),
    ok = nhttpc_h2_script_peer:command(Conn, {rst_stream, Id, no_error}),
    ok = down(FeederMRef),
    ?assertEqual(#{}, maps:get(resets, peer_stats(Conn))),
    ok = assert_only_pin(Slots),
    stop(Peer, Sup).

%% The response comes at once. The body that the peer does not credit
%% keeps its stream until the request deadline, where the client resets it.
deadline_resets_a_body_that_outlives_its_response(Config) ->
    {Peer, Sup, Conn} = start(pu_early_deadline, Config, #{credit => never}),
    Slots = pin_slot(pu_early_deadline),
    Body = {stream, counted(counters:new(1, []), binary:copy(<<$d>>, ?PIECE))},
    Start = erlang:monotonic_time(millisecond),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/early">>, Body), #{
            via => {pool, pu_early_deadline}, timeouts => #{request => ?EARLY_DEADLINE_MS}
        })
    ),
    Id = stream_id(Conn, 1),
    ok = wait_reset(Conn, Id),
    ?assert(erlang:monotonic_time(millisecond) - Start >= ?EARLY_DEADLINE_MS),
    ?assertEqual(#{Id => cancel}, maps:get(resets, peer_stats(Conn))),
    ok = assert_only_pin(Slots),
    stop(Peer, Sup).

%% The idle check does not close a connection that still sends a body.
idle_check_waits_for_a_body_that_outlives_its_response(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{credit => never}),
    Sup = start_pool(pu_early_idle, Port, #{timeouts => #{idle => ?EARLY_IDLE_MS}}),
    {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_early_idle)),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/early">>, pattern(?EARLY_IODATA)), #{via => {pool, pu_early_idle}})
    ),
    Id = stream_id(Conn, 1),
    MRef = monitor(process, ConnPid),
    receive
        {'DOWN', MRef, process, ConnPid, Reason} -> ct:fail({closed_with_a_body, Reason})
    after ?EARLY_IDLE_WAIT_MS -> ok
    end,
    ok = nhttpc_h2_script_peer:command(Conn, {credit, eager}),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{Id => ?EARLY_IODATA}, sent_by_client(Conn)),
    true = demonitor(MRef, [flush]),
    stop(Peer, Sup).

%% A GOAWAY makes the connection drain. It exits after the body that
%% outlives its response ends, not before.
goaway_waits_for_a_body_that_outlives_its_response(Config) ->
    {Peer, Sup, Conn} = start(pu_early_goaway, Config, #{credit => never}),
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_early_goaway)),
    MRef = monitor(process, ConnPid),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(post(<<"/early">>, pattern(?EARLY_IODATA)), #{
            via => {pool, pu_early_goaway}
        })
    ),
    Id = stream_id(Conn, 1),
    ok = nhttpc_h2_script_peer:command(Conn, {goaway, Id, no_error, <<>>}),
    ok = nhttpc_h2_script_peer:command(Conn, {ping, <<0:64>>}),
    ok = wait_until(fun() -> maps:get(ping_acks, peer_stats(Conn)) >= 1 end),
    ok = nhttpc_h2_script_peer:command(Conn, {credit, eager}),
    ok = wait_until(fun() -> lists:member(Id, request_ends(Conn)) end),
    ?assertEqual(#{Id => ?EARLY_IODATA}, sent_by_client(Conn)),
    ok = down(MRef),
    stop(Peer, Sup).

%% The caller has the response when the source fails. The stream is reset,
%% one warning reports the failure, and the connection goes on.
source_failure_after_the_response_is_logged(Config) ->
    ok = nhttpc_log_capture:attach(upload_failed_after_response),
    try
        {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
        Sup = start_pool(pu_late_failure, Port, #{}),
        {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
        {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
            versions => [http2], tls => #{verify => verify_none}
        }),
        {ok, [Conn, Opened]} = nhttpc_h2_script_peer:wait_connections(Peer, 2, ?WAIT_MS),
        lists:foreach(
            fun({Via, PeerConn, Last, Reason}) ->
                Body = {stream, gate(self(), Last)},
                ?assertMatch(
                    {ok, #{status := 200}}, nhttpc:request(post(<<"/early">>, Body), #{via => Via})
                ),
                gate_reached() ! go,
                Id = stream_id(PeerConn, 1),
                ok = wait_reset(PeerConn, Id),
                ?assertEqual(
                    [
                        #{
                            event => upload_failed_after_response,
                            level => warning,
                            version => http2,
                            stream_id => Id,
                            peer => {{127, 0, 0, 1}, Port},
                            reason => {body_error, {iterator, Reason}}
                        }
                    ],
                    nhttpc_log_capture:reports(?WAIT_MS)
                ),
                ?assertMatch(
                    {ok, #{status := 200}},
                    nhttpc:request(get_request(<<"/body/10">>), #{via => Via})
                )
            end,
            [
                {{pool, pu_late_failure}, Conn, {error, boom}, boom},
                {{conn, Connection}, Opened, {error, bang}, bang}
            ]
        ),
        ok = nhttpc:close(Connection),
        stop(Peer, Sup)
    after
        ok = nhttpc_log_capture:detach()
    end.

%% The caller gets the failure, so the log does not repeat it.
source_failure_before_the_response_is_not_logged(Config) ->
    ok = nhttpc_log_capture:attach(upload_failed_after_response),
    try
        {Peer, Sup, Conn} = start(pu_failure, Config, #{}),
        ?assertEqual(
            {error, {body_error, {iterator, boom}}},
            nhttpc:request(post(<<"/manual">>, {stream, fun() -> {error, boom} end}), #{
                via => {pool, pu_failure}
            })
        ),
        ok = wait_reset(Conn, stream_id(Conn, 1)),
        ?assertEqual([], nhttpc_log_capture:reports(0)),
        stop(Peer, Sup)
    after
        ok = nhttpc_log_capture:detach()
    end.

%% A socket that closed first has no peer address. The report still goes out.
source_failure_on_a_closed_socket_is_logged(_Config) ->
    ok = nhttpc_log_capture:attach(upload_failed_after_response),
    try
        ok = nhttpc_upload:report_late_failure(
            http2, 1, {error, closed}, {error, {body_error, {iterator, boom}}}
        ),
        ?assertMatch(
            [#{peer := undefined, reason := {body_error, {iterator, boom}}}],
            nhttpc_log_capture:reports(?WAIT_MS)
        )
    after
        ok = nhttpc_log_capture:detach()
    end.

%%%-----------------------------------------------------------------------------
%%% DRAINING EXIT
%%%-----------------------------------------------------------------------------

%% A close with unread input can drop what the peer did not read yet, so a
%% draining connection sends one PING and exits after its ACK. These cases
%% count the PINGs that the peer read.
draining_exit_pings_after_the_end_of_a_source(Config) ->
    Piece = binary:copy(<<$p>>, ?PIECE),
    lists:foreach(
        fun({Pool, Last, Octets}) ->
            {Peer, Sup, Conn} = start(Pool, Config, #{}),
            MRef = monitor_connection(Pool),
            {ok, #{status := 200}} = nhttpc:request(
                post(<<"/early">>, {stream, gate(self(), Last)}), #{via => {pool, Pool}}
            ),
            Feeder = gate_reached(),
            Id = stream_id(Conn, 1),
            ok = drain(Conn, Id),
            Feeder ! go,
            ok = down(MRef),
            #{request_ends := Ends, data_octets := Sent, pings := Pings} = peer_stats(Conn),
            ?assertEqual({[Id], Octets, 1}, {Ends, Sent, Pings}),
            stop(Peer, Sup)
        end,
        [
            {pu_drain_fin, fin, 0},
            {pu_drain_piece, {ok, Piece, chunks([])}, ?PIECE}
        ]
    ).

draining_exit_pings_after_the_reset_of_a_failed_source(Config) ->
    {Peer, Sup, Conn} = start(pu_drain_failed, Config, #{}),
    MRef = monitor_connection(pu_drain_failed),
    {ok, #{status := 200}} = nhttpc:request(
        post(<<"/early">>, {stream, gate(self(), {error, boom})}),
        #{via => {pool, pu_drain_failed}}
    ),
    Feeder = gate_reached(),
    Id = stream_id(Conn, 1),
    ok = drain(Conn, Id),
    Feeder ! go,
    ok = down(MRef),
    #{resets := Resets, pings := Pings} = peer_stats(Conn),
    ?assertEqual({#{Id => cancel}, 1}, {Resets, Pings}),
    stop(Peer, Sup).

%% The END_STREAM leaves before the response comes, and the response ends
%% the last request of the connection.
draining_exit_pings_after_a_late_response(Config) ->
    {Peer, Sup, Conn} = start(pu_drain_late, Config, #{}),
    MRef = monitor_connection(pu_drain_late),
    {Caller, CallerMRef} = async(fun() ->
        nhttpc:request(post(<<"/manual">>, pattern(?PIECE)), #{via => {pool, pu_drain_late}})
    end),
    Id = stream_id(Conn, 1),
    ok = drain(Conn, Id),
    ok = nhttpc_h2_script_peer:command(Conn, {headers, Id, [{<<":status">>, <<"200">>}], fin}),
    ?assertMatch({ok, #{status := 200}}, async_result(Caller, CallerMRef)),
    ok = down(MRef),
    ?assertEqual(1, maps:get(pings, peer_stats(Conn))),
    stop(Peer, Sup).

%% The GOAWAY finds a connection with no request.
draining_exit_pings_on_an_idle_connection(Config) ->
    {Peer, Sup, Conn} = start(pu_drain_idle, Config, #{}),
    MRef = monitor_connection(pu_drain_idle),
    {ok, #{status := 200}} = nhttpc:request(
        post(<<"/body/0">>, {stream, chunks([pattern(?PIECE)])}), #{via => {pool, pu_drain_idle}}
    ),
    Id = stream_id(Conn, 1),
    ok = nhttpc_h2_script_peer:command(Conn, {goaway, Id, no_error, <<>>}),
    ok = down(MRef),
    ?assertEqual(1, maps:get(pings, peer_stats(Conn))),
    stop(Peer, Sup).

draining_exit_pings_after_the_last_stream_of_a_connection(Config) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, #{}),
    Sup = start_pool(pu_drain_rotate, Port, #{max_streams_per_connection => 1}),
    {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    MRef = monitor_connection(pu_drain_rotate),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(get_request(<<"/body/10">>), #{via => {pool, pu_drain_rotate}})
    ),
    ok = down(MRef),
    ?assertEqual(1, maps:get(pings, peer_stats(Conn))),
    stop(Peer, Sup).

%% A peer that never answers the PING does not keep the connection.
draining_exit_stops_waiting_for_a_silent_peer(Config) ->
    {Peer, Sup, Conn} = start(pu_drain_silent, Config, #{ignore_pings => true}),
    MRef = monitor_connection(pu_drain_silent),
    {ok, #{status := 200}} = nhttpc:request(
        get_request(<<"/body/10">>), #{via => {pool, pu_drain_silent}}
    ),
    Id = stream_id(Conn, 1),
    Start = erlang:monotonic_time(millisecond),
    ok = nhttpc_h2_script_peer:command(Conn, {goaway, Id, no_error, <<>>}),
    ok = down(MRef, 2 * ?EXIT_BARRIER_MS),
    ?assert(erlang:monotonic_time(millisecond) - Start >= ?EXIT_BARRIER_MS),
    ?assertEqual(1, maps:get(pings, peer_stats(Conn))),
    stop(Peer, Sup).

%%%-----------------------------------------------------------------------------
%%% HTTP/3
%%%-----------------------------------------------------------------------------

h3_file_source_arrives_with_its_length(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_file_server, pu_h3_file, Config, #{
        max_body_size => ?H3_BODY_LIMIT
    }),
    Slots = pin_slot(pu_h3_file),
    Path = filename:join(proplists:get_value(priv_dir, Config), "upload_h3.bin"),
    Body = pattern(?H3_FILE_SIZE),
    ok = file:write_file(Path, Body),
    Result = nhttpc:request(post(<<"/length">>, {stream, {file, Path}}), #{
        via => {pool, pu_h3_file}, timeouts => #{request => ?LONG_TIMEOUT_MS}
    }),
    ?assertMatch({ok, #{status := 200}}, Result),
    {ok, #{headers := Headers, body := Echo}} = Result,
    ?assertEqual(
        integer_to_binary(?H3_FILE_SIZE), nhttp_headers:get(<<"x-content-length">>, Headers)
    ),
    ?assertEqual({?H3_FILE_SIZE, erlang:md5(Body)}, {byte_size(Echo), erlang:md5(Echo)}),
    ok = assert_only_pin(Slots),
    stop_h3(Server, Sup).

h3_iterator_without_size_arrives_intact(Config) ->
    {Server, Port, Sup} = start_h3(pu_h3_iter_server, pu_h3_iter, Config, #{}),
    Slots = pin_slot(pu_h3_iter),
    Whole = pattern(?LARGE_CHUNK + 3 * ?PIECE),
    Sizes = [1, ?PIECE - 1, ?PIECE, ?PIECE + 1, ?LARGE_CHUNK - 1],
    Chunks = split(Whole, Sizes),
    {ok, Connection} = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, #{
        versions => [http3], tls => #{cacertfile => ca_file()}
    }),
    lists:foreach(
        fun(Via) ->
            {ok, #{status := 200, headers := Headers, body := Echo}} =
                nhttpc:request(post(<<"/length">>, {stream, chunks(Chunks)}), #{via => Via}),
            ?assertEqual(<<"none">>, nhttp_headers:get(<<"x-content-length">>, Headers)),
            ?assertEqual(erlang:md5(Whole), erlang:md5(Echo))
        end,
        [{pool, pu_h3_iter}, {conn, Connection}]
    ),
    ok = assert_only_pin(Slots),
    ok = nhttpc:close(Connection),
    stop_h3(Server, Sup).

%% The peer gives each request stream ?SMALL_WINDOW octets, answers at
%% once and never reads the body, so the window stays closed. The source
%% runs on after the response (RFC 9114 Section 4.1.2), and the iterator
%% is called for the octets of the window and for one chunk more.
h3_small_window_stops_the_iterator(Config) ->
    {Peer, Sup} = start_h3_peer(pu_h3_window, respond_unread, small_window(), Config),
    Slots = pin_slot(pu_h3_window),
    Calls = counters:new(1, []),
    Owner = upload_owner(counted(Calls, binary:copy(<<$s>>, ?STALL_CHUNK)), pu_h3_window),
    ?assertMatch({ok, #{status := 200, body := <<"early">>}}, owner_result(Owner)),
    Stalled = settled(fun() -> counters:get(Calls, 1) end),
    ct:pal("iterator calls behind a window of ~p octets: ~p", [?SMALL_WINDOW, Stalled]),
    ?assert(Stalled > 0),
    ?assert(Stalled =< ?SMALL_WINDOW div ?STALL_CHUNK + 1),
    ?assert(h3_held(pu_h3_window) > 0),
    {request, StreamId, nofin} = peer_report(Peer, request),
    Owner ! stop,
    ?assertEqual({stream_reset, StreamId, ?H3_REQUEST_CANCELLED}, peer_report(Peer, stream_reset)),
    ok = wait_until(fun() -> h3_held(pu_h3_window) =:= 0 end),
    ok = assert_only_pin(Slots),
    stop_h3_peer(Peer, Sup).

h3_second_request_while_an_upload_waits(Config) ->
    {Peer, Sup} = start_h3_peer(pu_h3_second, respond_unread, small_window(), Config),
    Calls = counters:new(1, []),
    Owner = upload_owner(counted(Calls, binary:copy(<<$w>>, ?STALL_CHUNK)), pu_h3_second),
    ?assertMatch({ok, #{status := 200}}, owner_result(Owner)),
    Stalled = settled(fun() -> counters:get(Calls, 1) end),
    ?assert(Stalled > 0),
    Started = erlang:monotonic_time(millisecond),
    ?assertMatch(
        {ok, #{status := 200}},
        nhttpc:request(get_request(<<"/after">>), #{via => {pool, pu_h3_second}})
    ),
    ?assert(erlang:monotonic_time(millisecond) - Started < ?SECOND_REQUEST_MS),
    ?assertEqual(Stalled, counters:get(Calls, 1)),
    ?assert(h3_held(pu_h3_second) > 0),
    ?assertEqual(1, tuple_size(pool_connections(pu_h3_second))),
    Owner ! stop,
    ok = wait_until(fun() -> h3_held(pu_h3_second) =:= 0 end),
    stop_h3_peer(Peer, Sup).

h3_iterator_error_resets_the_stream(Config) ->
    {Peer, Sup} = start_h3_peer(pu_h3_error, hold_response, #{}, Config),
    Slots = pin_slot(pu_h3_error),
    Body = {stream, chunks_then([<<"part">>], fun() -> {error, boom} end)},
    ?assertEqual(
        {error, {body_error, {iterator, boom}}},
        nhttpc:request(post(<<"/manual">>, Body), #{via => {pool, pu_h3_error}})
    ),
    {request, StreamId, nofin} = peer_report(Peer, request),
    ?assertEqual({stream_reset, StreamId, ?H3_REQUEST_CANCELLED}, peer_report(Peer, stream_reset)),
    ?assertEqual(0, h3_held(pu_h3_error)),
    ok = assert_only_pin(Slots),
    stop_h3_peer(Peer, Sup).

%% nhttp answers a `content-length` above `max_body_size` with a 413 and
%% STOP_SENDING at HEADERS. The source stops long before its end.
h3_body_above_the_limit_gets_413(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_limit_server, pu_h3_limit, Config, #{
        max_body_size => ?H3_LIMIT
    }),
    Via = #{via => {pool, pu_h3_limit}},
    Slots = pin_slot(pu_h3_limit),
    Before = upload_processes(),
    Calls = counters:new(1, []),
    Body = {stream, counted(Calls, binary:copy(<<$o>>, ?PIECE)), #{size => ?H3_OVER_LIMIT}},
    ?assertMatch({ok, #{status := 413}}, nhttpc:request(post(<<"/echo">>, Body), Via)),
    ok = wait_until(fun() -> upload_processes() -- Before =:= [] end),
    ok = wait_until(fun() -> h3_held(pu_h3_limit) =:= 0 end),
    ?assert(counters:get(Calls, 1) * ?PIECE < ?H3_OVER_LIMIT),
    ok = assert_only_pin(Slots),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/hello">>), Via)),
    stop_h3(Server, Sup).

%% The owner exits while the iterator waits in a call, so the upload
%% process cannot see the exit. The connection stops it.
h3_owner_exit_stops_the_iterator(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_owner_server, pu_h3_owner, Config, #{}),
    Via = #{via => {pool, pu_h3_owner}},
    Slots = pin_slot(pu_h3_owner),
    Test = self(),
    Owner = spawn(fun() ->
        nhttpc:request(
            post(<<"/echo">>, {stream, chunks_then([<<"first">>], gate(Test, fin))}), Via
        )
    end),
    FeederMRef = monitor(process, gate_reached()),
    exit(Owner, kill),
    ok = down(FeederMRef),
    ok = wait_until(fun() -> h3_held(pu_h3_owner) =:= 0 end),
    ok = assert_only_pin(Slots),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/hello">>), Via)),
    stop_h3(Server, Sup).

h3_request_timeout_stops_the_iterator(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_timeout_server, pu_h3_timeout, Config, #{}),
    Slots = pin_slot(pu_h3_timeout),
    Test = self(),
    {Uploader, MRef} = async(fun() ->
        nhttpc:request(post(<<"/echo">>, {stream, gate(Test, fin)}), #{
            via => {pool, pu_h3_timeout}, timeouts => #{request => ?SHORT_TIMEOUT_MS}
        })
    end),
    FeederMRef = monitor(process, gate_reached()),
    ?assertEqual({error, {timeout, request}}, async_result(Uploader, MRef)),
    ok = down(FeederMRef),
    ok = wait_until(fun() -> h3_held(pu_h3_timeout) =:= 0 end),
    ok = assert_only_pin(Slots),
    stop_h3(Server, Sup).

h3_connection_exit_stops_the_iterator(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_exit_server, pu_h3_exit, Config, #{}),
    Test = self(),
    {Uploader, MRef} = async(fun() ->
        nhttpc:request(post(<<"/echo">>, {stream, gate(Test, fin)}), #{via => {pool, pu_h3_exit}})
    end),
    FeederMRef = monitor(process, gate_reached()),
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(pu_h3_exit)),
    exit(ConnPid, kill),
    ?assertEqual({error, {connect_error, closed}}, async_result(Uploader, MRef)),
    ok = down(FeederMRef),
    stop_h3(Server, Sup).

%% RFC 9114 Section 4.1.2: a complete response with no STOP_SENDING
%% reaches the caller at once, and the source still runs to its end.
h3_response_before_the_end_keeps_sending(Config) ->
    {Peer, Sup} = start_h3_peer(pu_h3_early, respond_early, #{}, Config),
    Slots = pin_slot(pu_h3_early),
    Body = {stream, repeat(?H3_EARLY_PIECES, binary:copy(<<$e>>, ?PIECE))},
    ?assertMatch(
        {ok, #{status := 200, body := <<"early">>}},
        nhttpc:request(post(<<"/manual">>, Body), #{via => {pool, pu_h3_early}})
    ),
    {request, StreamId, nofin} = peer_report(Peer, request),
    ?assertEqual(
        {body_end, StreamId, ?H3_EARLY_PIECES * ?PIECE}, peer_report(Peer, body_end)
    ),
    ok = wait_until(fun() -> h3_held(pu_h3_early) =:= 0 end),
    ok = assert_only_pin(Slots),
    stop_h3_peer(Peer, Sup).

h3_source_failure_after_the_response_is_logged(Config) ->
    ok = nhttpc_log_capture:attach(upload_failed_after_response),
    try
        {Peer, Sup} = start_h3_peer(pu_h3_late_failure, respond_early, #{}, Config),
        Slots = pin_slot(pu_h3_late_failure),
        ?assertMatch(
            {ok, #{status := 200, body := <<"early">>}},
            nhttpc:request(post(<<"/manual">>, {stream, gate(self(), {error, boom})}), #{
                via => {pool, pu_h3_late_failure}
            })
        ),
        gate_reached() ! go,
        {request, StreamId, nofin} = peer_report(Peer, request),
        ?assertEqual(
            {stream_reset, StreamId, ?H3_REQUEST_CANCELLED}, peer_report(Peer, stream_reset)
        ),
        ?assertMatch(
            [
                #{
                    level := warning,
                    version := http3,
                    stream_id := StreamId,
                    peer := {{127, 0, 0, 1}, _Port},
                    reason := {body_error, {iterator, boom}}
                }
            ],
            nhttpc_log_capture:reports(?WAIT_MS)
        ),
        ok = assert_only_pin(Slots),
        stop_h3_peer(Peer, Sup)
    after
        ok = nhttpc_log_capture:detach()
    end.

h3_stream_with_a_source_is_refused(Config) ->
    {Server, _Port, Sup} = start_h3(pu_h3_refuse_server, pu_h3_refuse, Config, #{}),
    Via = #{via => {pool, pu_h3_refuse}},
    Before = upload_processes(),
    Calls = counters:new(1, []),
    ?assertEqual(
        {error, {invalid_opts, stream_requires_http2}},
        nhttpc:stream(post(<<"/echo">>, {stream, counted(Calls, <<"x">>)}), Via)
    ),
    ?assertEqual(
        {error, {invalid_opts, stream_requires_http2}},
        nhttpc:stream(get_request(<<"/hello">>), Via)
    ),
    ok = wait_until(fun() -> upload_processes() -- Before =:= [] end),
    ?assertEqual(0, counters:get(Calls, 1)),
    ?assertMatch({ok, #{status := 200}}, nhttpc:request(get_request(<<"/hello">>), Via)),
    stop_h3(Server, Sup).

%%%-----------------------------------------------------------------------------
%%% ITERATORS
%%%-----------------------------------------------------------------------------

-spec chunks([iodata()]) -> nhttpc:iterator().
chunks(Chunks) ->
    chunks_then(Chunks, fun() -> fin end).

-doc "The chunks of the list, and then what `Last` gives.".
-spec chunks_then([iodata()], nhttpc:iterator()) -> nhttpc:iterator().
chunks_then([], Last) ->
    Last;
chunks_then([Chunk | Rest], Last) ->
    fun() -> {ok, Chunk, chunks_then(Rest, Last)} end.

-spec repeat(non_neg_integer(), binary()) -> nhttpc:iterator().
repeat(0, _Chunk) ->
    fun() -> fin end;
repeat(Left, Chunk) ->
    fun() -> {ok, Chunk, repeat(Left - 1, Chunk)} end.

-doc "An iterator with no end that counts its calls.".
-spec counted(counters:counters_ref(), binary()) -> nhttpc:iterator().
counted(Calls, Chunk) ->
    fun() ->
        ok = counters:add(Calls, 1, 1),
        {ok, Chunk, counted(Calls, Chunk)}
    end.

-doc "The chunks of the list, with a count of each call, the last one too.".
-spec counted_chunks(counters:counters_ref(), [binary()]) -> nhttpc:iterator().
counted_chunks(Calls, Chunks) ->
    fun() ->
        ok = counters:add(Calls, 1, 1),
        case Chunks of
            [] -> fin;
            [Chunk | Rest] -> {ok, Chunk, counted_chunks(Calls, Rest)}
        end
    end.

-doc "An iterator that tells the test which process runs it and waits for `go`.".
-spec gate(pid(), Result) -> nhttpc:iterator() when
    Result :: {ok, iodata(), nhttpc:iterator()} | fin | {error, term()}.
gate(Test, Result) ->
    fun() ->
        Test ! {gate, self()},
        receive
            go -> Result
        end
    end.

-spec gate_reached() -> pid().
gate_reached() ->
    receive
        {gate, Feeder} -> Feeder
    after ?WAIT_MS -> ct:fail("the iterator never ran")
    end.

%%%-----------------------------------------------------------------------------
%%% PEER AND POOL
%%%-----------------------------------------------------------------------------

-spec start(atom(), [tuple()], nhttpc_h2_script_peer:opts()) -> {pid(), pid(), pid()}.
start(Pool, Config, PeerOpts) ->
    {Peer, Port} = nhttpc_h2_script_peer:start(Config, PeerOpts),
    Sup = start_pool(Pool, Port, #{}),
    {ok, [Conn]} = nhttpc_h2_script_peer:wait_connections(Peer, 1, ?WAIT_MS),
    {Peer, Sup, Conn}.

-spec start_pool(atom(), inet:port_number(), map()) -> pid().
start_pool(Pool, Port, Extra) ->
    Opts = maps:merge(
        #{
            host => <<"127.0.0.1">>,
            port => Port,
            size => 1,
            max_overflow => 0,
            tls => #{verify => verify_none},
            versions => [http2]
        },
        Extra
    ),
    {ok, Sup} = nhttpc:start_link(Pool, Opts),
    unlink(Sup),
    ok = nhttpc_pool:wait_ready(Pool, ?WAIT_MS),
    Sup.

-spec stop(pid(), pid()) -> ok.
stop(Peer, Sup) ->
    exit(Sup, shutdown),
    timer:sleep(?STOP_SETTLE_MS),
    nhttpc_h2_script_peer:stop(Peer),
    ok.

-spec start_http1(atom(), atom()) -> {pid(), pid()}.
start_http1(ServerName, Pool) ->
    {ok, Server} = nhttp:start_link(ServerName, #{
        port => 0, handler => nhttp_test_handler, versions => [http1_1]
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    {ok, Sup} = nhttpc:start_link(Pool, #{
        host => <<"127.0.0.1">>,
        port => Port,
        size => 1,
        max_overflow => 0,
        versions => [http1_1]
    }),
    unlink(Sup),
    ok = nhttpc_pool:wait_ready(Pool, ?WAIT_MS),
    {Server, Sup}.

-spec stop_http1(pid(), pid()) -> ok.
stop_http1(Server, Sup) ->
    exit(Sup, shutdown),
    timer:sleep(?STOP_SETTLE_MS),
    nhttp:stop(Server).

-doc "The `{ConnPid, Slots}` pairs that the lock-free checkout of the pool reads.".
-spec pool_connections(atom()) -> tuple().
pool_connections(Pool) ->
    nhttpc_registry:get_multiplexed_conns(registry(Pool)).

-doc "Monitor the one connection of the pool.".
-spec monitor_connection(atom()) -> reference().
monitor_connection(Pool) ->
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(Pool)),
    monitor(process, ConnPid).

-doc "Send a GOAWAY that keeps the streams up to `Id`, and wait until the client read it.".
-spec drain(pid(), nhttp_lib:stream_id()) -> ok.
drain(Conn, Id) ->
    ok = nhttpc_h2_script_peer:command(Conn, {goaway, Id, no_error, <<>>}),
    ok = nhttpc_h2_script_peer:command(Conn, {ping, <<0:64>>}),
    wait_until(fun() -> maps:get(ping_acks, peer_stats(Conn)) >= 1 end).

-doc "The connection processes under the connection supervisor of the pool.".
-spec pool_members(atom()) -> [{pid(), term()}].
pool_members(Pool) ->
    ConnSup = nhttpc_pool:lookup_conn_sup(Pool),
    [{Pid, Id} || {Id, Pid, _Type, _Modules} <- supervisor:which_children(ConnSup), is_pid(Pid)].

-spec registry(atom()) -> ets:tid().
registry(Pool) ->
    Sup = nhttpc_pool:lookup_sup(Pool),
    [Tab] = [
        T
     || T <- ets:all(), ets:info(T, owner) =:= Sup, ets:info(T, name) =:= nhttpc_registry
    ],
    Tab.

-spec peer_stats(pid()) -> nhttpc_h2_script_peer:stats().
peer_stats(Conn) ->
    nhttpc_h2_script_peer:stats(Conn).

-doc "The streams whose request END_STREAM reached the peer.".
-spec request_ends(pid()) -> [nhttp_lib:stream_id()].
request_ends(Conn) ->
    maps:get(request_ends, peer_stats(Conn)).

-doc "The request octets that the peer got on each stream.".
-spec sent_by_client(pid()) -> #{nhttp_lib:stream_id() => non_neg_integer()}.
sent_by_client(Conn) ->
    maps:get(request_octets_streams, peer_stats(Conn)).

-doc "The identifier of the `Nth` stream the client opened on this connection.".
-spec stream_id(pid(), pos_integer()) -> nhttp_lib:stream_id().
stream_id(Conn, Nth) ->
    ok = wait_until(fun() -> maps:get(requests, peer_stats(Conn)) >= Nth end),
    lists:nth(Nth, lists:reverse(maps:get(streams, peer_stats(Conn)))).

-spec wait_reset(pid(), nhttp_lib:stream_id()) -> ok.
wait_reset(Conn, Id) ->
    wait_until(fun() -> maps:is_key(Id, maps:get(resets, peer_stats(Conn))) end).

-spec wait_until(fun(() -> boolean())) -> ok.
wait_until(Check) ->
    wait_until(Check, ?WAIT_MS).

-spec wait_until(fun(() -> boolean()), integer()) -> ok.
wait_until(Check, Remaining) ->
    case Check() of
        true ->
            ok;
        false when Remaining =< 0 ->
            ct:fail("the condition never held");
        false ->
            timer:sleep(?POLL_MS),
            wait_until(Check, Remaining - ?POLL_MS)
    end.

%%%-----------------------------------------------------------------------------
%%% REQUESTS AND EVENTS
%%%-----------------------------------------------------------------------------

-spec get_request(binary()) -> nhttp_lib:request().
get_request(Path) ->
    #{method => get, path => Path, headers => []}.

-spec post(binary(), term()) -> map().
post(Path, Body) ->
    #{method => post, path => Path, headers => [], body => Body}.

-spec event(nhttpc:handle()) -> nhttpc:event().
event(H) ->
    receive
        {nhttpc, H, Event} -> Event
    after ?WAIT_MS -> ct:fail("no event")
    end.

-doc "`quiet` when the mailbox holds no event of the handle after a settle time.".
-spec quiet(nhttpc:handle()) -> quiet | nhttpc:event().
quiet(H) ->
    receive
        {nhttpc, H, Event} -> Event
    after ?QUIET_MS -> quiet
    end.

-doc "Run `Fun` in a process of its own. `async_result/2` gives what it returned.".
-spec async(fun(() -> term())) -> {pid(), reference()}.
async(Fun) ->
    spawn_monitor(fun() -> exit({async_result, Fun()}) end).

-spec async_result(pid(), reference()) -> term().
async_result(Pid, MRef) ->
    receive
        {'DOWN', MRef, process, Pid, {async_result, Result}} -> Result;
        {'DOWN', MRef, process, Pid, Reason} -> ct:fail({async_exit, Reason})
    after ?LONG_TIMEOUT_MS -> ct:fail("the call never returned")
    end.

-spec down(reference()) -> ok.
down(MRef) ->
    down(MRef, ?WAIT_MS).

-spec down(reference(), pos_integer()) -> ok.
down(MRef, WaitMs) ->
    receive
        {'DOWN', MRef, process, _Pid, _Reason} -> ok
    after WaitMs -> ct:fail("the process never exited")
    end.

%%%-----------------------------------------------------------------------------
%%% HEAP SAMPLER
%%%-----------------------------------------------------------------------------

-spec start_heap_sampler(pid()) -> pid().
start_heap_sampler(ConnPid) ->
    Owner = self(),
    spawn_link(fun() -> heap_sampler(ConnPid, Owner, 0) end).

-spec stop_heap_sampler(pid()) -> non_neg_integer().
stop_heap_sampler(Sampler) ->
    Sampler ! {stop, self()},
    receive
        {heap, Sampler, Max} -> Max
    after ?WAIT_MS -> ct:fail("the heap sampler never answered")
    end.

-spec heap_sampler(pid(), pid(), non_neg_integer()) -> ok.
heap_sampler(ConnPid, Owner, Max) ->
    receive
        {stop, Owner} ->
            Owner ! {heap, self(), Max},
            ok
    after ?HEAP_SAMPLE_MS ->
        case erlang:process_info(ConnPid, total_heap_size) of
            {total_heap_size, Words} -> heap_sampler(ConnPid, Owner, max(Max, Words));
            undefined -> heap_sampler(ConnPid, Owner, Max)
        end
    end.

%%%-----------------------------------------------------------------------------
%%% HTTP/3 SERVER, PEER AND POOL
%%%-----------------------------------------------------------------------------

-spec start_h3(atom(), atom(), [tuple()], map()) -> {pid(), inet:port_number(), pid()}.
start_h3(ServerName, Pool, Config, Extra) ->
    {ok, Server} = nhttp:start_link(ServerName, Extra#{
        port => 0,
        versions => [http3],
        tls => #{
            certfile => proplists:get_value(certfile, Config),
            keyfile => proplists:get_value(keyfile, Config)
        },
        handler => nhttpc_h3_test_handler
    }),
    unlink(Server),
    {ok, Port} = nhttp:get_port(Server),
    {Server, Port, start_h3_pool(Pool, Port)}.

-spec start_h3_pool(atom(), inet:port_number()) -> pid().
start_h3_pool(Pool, Port) ->
    {ok, Sup} = nhttpc:start_link(Pool, #{
        host => <<"127.0.0.1">>,
        port => Port,
        size => 1,
        max_overflow => 0,
        versions => [http3],
        tls => #{cacertfile => ca_file()}
    }),
    unlink(Sup),
    ok = nhttpc_pool:wait_ready(Pool, ?H3_WAIT_MS),
    Sup.

-spec stop_h3(pid(), pid()) -> ok.
stop_h3(Server, Sup) ->
    exit(Sup, shutdown),
    timer:sleep(?STOP_SETTLE_MS),
    nhttp:stop(Server).

-spec start_h3_peer(atom(), nhttpc_h3_raw_peer:mode(), map(), [tuple()]) -> {pid(), pid()}.
start_h3_peer(Pool, Mode, Transport, Config) ->
    {ok, Peer, Port} = nhttpc_h3_raw_peer:start(
        proplists:get_value(certfile, Config),
        proplists:get_value(keyfile, Config),
        Mode,
        Transport
    ),
    {Peer, start_h3_pool(Pool, Port)}.

-spec stop_h3_peer(pid(), pid()) -> ok.
stop_h3_peer(Peer, Sup) ->
    exit(Sup, shutdown),
    timer:sleep(?STOP_SETTLE_MS),
    nhttpc_h3_raw_peer:stop(Peer).

-doc "The next report of the raw peer whose tag is `Tag`.".
-spec peer_report(pid(), atom()) -> tuple().
peer_report(Peer, Tag) ->
    receive
        {nhttpc_h3_raw_peer, Peer, Report} when element(1, Report) =:= Tag -> Report
    after ?WAIT_MS -> ct:fail("the raw peer did not report ~p", [Tag])
    end.

-doc "Transport options that give each request stream ?SMALL_WINDOW octets of credit.".
-spec small_window() -> map().
small_window() ->
    #{initial_max_stream_data_bidi_remote => ?SMALL_WINDOW}.

-doc """
Run `nhttpc:request/2` with a source body in a process that sends the
result to the test and lives on until `stop`, so the source can run
after the response.
""".
-spec upload_owner(nhttpc:iterator(), atom()) -> pid().
upload_owner(Iterator, Pool) ->
    Test = self(),
    spawn(fun() ->
        Result = nhttpc:request(post(<<"/manual">>, {stream, Iterator}), #{via => {pool, Pool}}),
        Test ! {upload_result, self(), Result},
        receive
            stop -> ok
        end
    end).

-spec owner_result(pid()) -> term().
owner_result(Owner) ->
    receive
        {upload_result, Owner, Result} -> Result
    after ?WAIT_MS -> ct:fail("the request never returned")
    end.

-doc "The streams of the one connection of the pool that hold frames or a body.".
-spec h3_held(atom()) -> non_neg_integer().
h3_held(Pool) ->
    [{ConnPid, _Slots}] = tuple_to_list(pool_connections(Pool)),
    #{state := {_Phase, #{held_sends := Held}}} =
        nhttpc_h3_conn:format_status(#{state => sys:get_state(ConnPid)}),
    Held.

-doc "The live upload processes of the node.".
-spec upload_processes() -> [pid()].
upload_processes() ->
    [P || P <- processes(), proc_lib:translate_initial_call(P) =:= {nhttpc_upload, init, 3}].

-doc """
Hold one stream slot of the connection of `Pool` for the test. A slot
released twice then shows as a live count under one, and not as an
underflow that the count resets to zero.
""".
-spec pin_slot(atom()) -> nhttpc_stream_slots:slots().
pin_slot(Pool) ->
    [{_ConnPid, Slots}] = tuple_to_list(pool_connections(Pool)),
    ok = nhttpc_stream_slots:reserve(Slots),
    Slots.

-doc "The live count settles at the slot that `pin_slot/1` holds, which then goes back.".
-spec assert_only_pin(nhttpc_stream_slots:slots()) -> ok.
assert_only_pin(Slots) ->
    ?assertEqual(1, settled(fun() -> nhttpc_stream_slots:live(Slots) end)),
    nhttpc_stream_slots:release(Slots).

-doc "The value of `Read` once two reads ?QUIET_MS apart agree and it is above zero.".
-spec settled(fun(() -> non_neg_integer())) -> non_neg_integer().
settled(Read) ->
    ok = wait_until(fun() -> Read() > 0 end),
    settled(Read, Read()).

-spec settled(fun(() -> non_neg_integer()), non_neg_integer()) -> non_neg_integer().
settled(Read, Last) ->
    timer:sleep(?QUIET_MS),
    case Read() of
        Last -> Last;
        Next -> settled(Read, Next)
    end.

-spec ca_file() -> file:filename().
ca_file() ->
    filename:join([code:lib_dir(nhttpc), "test", "conf", "ca.pem"]).

-doc "A body whose period of 251 octets does not divide the DATA frame payload.".
-spec pattern(non_neg_integer()) -> binary().
pattern(Size) ->
    Period = <<<<I>> || I <- lists:seq(0, ?PATTERN_PERIOD - 1)>>,
    binary:part(binary:copy(Period, Size div ?PATTERN_PERIOD + 1), 0, Size).

-doc "`Whole` cut at the sizes of the list, and the rest as the last chunk.".
-spec split(binary(), [pos_integer()]) -> [binary()].
split(Rest, []) ->
    [Rest];
split(Whole, [Size | Sizes]) ->
    <<Chunk:Size/binary, Rest/binary>> = Whole,
    [Chunk | split(Rest, Sizes)].
