%%%-----------------------------------------------------------------------------
%%% @doc HTTP/3 client connection process test suite.
%%%
%%% Integration tests for nhttpc_h3_conn using a real QUIC server
%%% (nquic listener + nhttp_h3_conn). Exercises connection lifecycle,
%%% request/response handling, multiplexing, cancellation, timeouts,
%%% draining, and sys callbacks.
%%% @end
%%%-----------------------------------------------------------------------------
-module(nhttpc_h3_conn_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(H3_SLOT_CAP, 100).
-define(LARGE_BODY_LIMIT, 33554432).
-define(ABOVE_WINDOW_SIZES, [1048576, 2097152, 16777216]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CT CALLBACKS
%%%-----------------------------------------------------------------------------
-export([
    all/0,
    suite/0,
    groups/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_group/2,
    end_per_group/2,
    init_per_testcase/2,
    end_per_testcase/2
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - LIFECYCLE TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_start_link/1,
    h3_stop/1,
    h3_connect_timeout/1,
    h3_connect_error/1,
    h3_ingests_server_settings/1,
    h3_pool_integration/1,
    h3_connection_error_paths/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - REQUEST TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_get_request/1,
    h3_post_with_body/1,
    h3_empty_body/1,
    h3_invalid_body_is_rejected/1,
    h3_multiple_sequential/1,
    h3_large_response/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - MULTIPLEXING TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_concurrent_requests/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - CANCEL TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_cancel_unknown/1,
    h3_cancel_in_flight/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - TIMEOUT TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_request_timeout/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - PING TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_ping_ready/1,
    h3_ping_after_stop/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - DRAINING TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_draining_rejects_wait_ready/1,
    h3_draining_send_rejected/1,
    h3_draining_stop/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - SYS CALLBACK TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_sys_get_state/1,
    h3_sys_callbacks/1,
    h3_stop_kill/1,
    h3_call_timeout/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - WIRE PATH TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_stream_multi_frame/1,
    h3_stream_trailers/1,
    h3_stream_reset_abort/1,
    h3_handler_crash/1,
    h3_large_data_frames/1,
    h3_body_above_limit_gets_413/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - RAW PEER TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_cancel_stops_response_stream/1,
    h3_request_timeout_stops_response_stream/1,
    h3_reserved_uni_stream_is_stopped/1,
    h3_server_bidi_stream_closes_connection/1,
    h3_stop_sending_keeps_response/1,
    h3_cancel_stops_the_upload/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - BODIES ABOVE THE PEER WINDOW
%%%-----------------------------------------------------------------------------
-export([
    h3_pool_body_above_window/1,
    h3_conn_body_above_window/1,
    h3_bodies_above_conn_window/1,
    h3_small_request_while_body_waits/1,
    h3_cancel_drops_held_body/1,
    h3_request_timeout_drops_held_body/1,
    h3_small_stream_window_peer/1,
    h3_held_body_gets_413/1,
    h3_early_response_keeps_sending/1,
    h3_body_after_response_holds_the_slot/1,
    h3_body_end_after_response_frees_the_slot/1,
    h3_body_end_after_response_tells_the_pool/1,
    h3_open_waits_for_late_settings/1,
    h3_body_after_response_meets_deadline/1,
    h3_peer_reset_stops_held_body/1
]).

%%%-----------------------------------------------------------------------------
%%% EXPORTS - FAULT LOOP TESTS
%%%-----------------------------------------------------------------------------
-export([
    h3_goaway_drains/1,
    h3_idle_close/1,
    h3_idle_reschedule/1,
    h3_idle_infinity/1,
    h3_idle_with_pending/1,
    h3_ready_exit_parent/1,
    h3_ready_exit_signals/1,
    h3_draining_message_matrix/1,
    h3_draining_request_timeout/1,
    h3_host_variants/1,
    h3_port_443_authority/1,
    h3_ets_tracking/1,
    h3_ets_badarg/1,
    h3_ready_unified_cancel/1,
    h3_idle_close_no_pool/1,
    h3_draining_exit_parent/1
]).

%%%-----------------------------------------------------------------------------
%%% CT CALLBACKS
%%%-----------------------------------------------------------------------------

suite() ->
    [{timetrap, {minutes, 3}}].

all() ->
    [
        {group, lifecycle},
        {group, requests},
        {group, multiplexing},
        {group, cancel},
        {group, timeout},
        {group, ping},
        {group, draining},
        {group, sys_callbacks},
        {group, wire_paths},
        {group, raw_peer},
        {group, above_window},
        {group, readiness},
        {group, faults}
    ].

groups() ->
    [
        {lifecycle, [sequence], [
            h3_start_link,
            h3_stop,
            h3_ingests_server_settings,
            h3_connect_timeout,
            h3_connect_error,
            h3_pool_integration,
            h3_connection_error_paths
        ]},
        {requests, [sequence], [
            h3_get_request,
            h3_post_with_body,
            h3_empty_body,
            h3_invalid_body_is_rejected,
            h3_multiple_sequential,
            h3_large_response
        ]},
        {multiplexing, [sequence], [
            h3_concurrent_requests
        ]},
        {cancel, [sequence], [
            h3_cancel_unknown,
            h3_cancel_in_flight
        ]},
        {timeout, [sequence], [
            h3_request_timeout
        ]},
        {ping, [sequence], [
            h3_ping_ready,
            h3_ping_after_stop
        ]},
        {draining, [sequence], [
            h3_draining_rejects_wait_ready,
            h3_draining_send_rejected,
            h3_draining_stop
        ]},
        {sys_callbacks, [sequence], [
            h3_sys_get_state,
            h3_sys_callbacks,
            h3_stop_kill,
            h3_call_timeout
        ]},
        {wire_paths, [sequence], [
            h3_stream_multi_frame,
            h3_stream_trailers,
            h3_stream_reset_abort,
            h3_handler_crash,
            h3_large_data_frames,
            h3_body_above_limit_gets_413
        ]},
        {raw_peer, [sequence], [
            h3_cancel_stops_response_stream,
            h3_request_timeout_stops_response_stream,
            h3_reserved_uni_stream_is_stopped,
            h3_server_bidi_stream_closes_connection,
            h3_stop_sending_keeps_response,
            h3_cancel_stops_the_upload
        ]},
        {above_window, [sequence], [
            h3_pool_body_above_window,
            h3_conn_body_above_window,
            h3_bodies_above_conn_window,
            h3_small_request_while_body_waits,
            h3_cancel_drops_held_body,
            h3_request_timeout_drops_held_body,
            h3_small_stream_window_peer,
            h3_held_body_gets_413,
            h3_early_response_keeps_sending,
            h3_body_after_response_meets_deadline,
            h3_peer_reset_stops_held_body,
            h3_body_after_response_holds_the_slot,
            h3_body_end_after_response_frees_the_slot,
            h3_body_end_after_response_tells_the_pool
        ]},
        {readiness, [], [
            h3_open_waits_for_late_settings
        ]},
        {faults, [], [
            h3_goaway_drains,
            h3_idle_close,
            h3_idle_reschedule,
            h3_idle_infinity,
            h3_idle_with_pending,
            h3_ready_exit_parent,
            h3_ready_exit_signals,
            h3_draining_message_matrix,
            h3_draining_request_timeout,
            h3_host_variants,
            h3_port_443_authority,
            h3_ets_tracking,
            h3_ets_badarg,
            h3_ready_unified_cancel,
            h3_idle_close_no_pool,
            h3_draining_exit_parent
        ]}
    ].

init_per_suite(Config) ->
    application:ensure_all_started(ssl),
    application:ensure_all_started(crypto),
    PrivDir = proplists:get_value(priv_dir, Config, ""),
    ProjectRoot = find_project_root(PrivDir),
    ConfDir = filename:join([ProjectRoot, "test", "conf"]),
    CertFile = filename:join(ConfDir, "server.pem"),
    KeyFile = filename:join(ConfDir, "server.key"),
    case filelib:is_file(CertFile) andalso filelib:is_file(KeyFile) of
        true ->
            [{certfile, CertFile}, {keyfile, KeyFile} | Config];
        false ->
            ct:log("Warning: TLS certificates not found at ~s", [ConfDir]),
            Config
    end.

end_per_suite(_Config) ->
    ok.

init_per_group(Group, Config) when
    Group =:= lifecycle;
    Group =:= requests;
    Group =:= multiplexing;
    Group =:= cancel;
    Group =:= timeout;
    Group =:= ping;
    Group =:= draining;
    Group =:= sys_callbacks;
    Group =:= wire_paths;
    Group =:= faults
->
    CertFile = proplists:get_value(certfile, Config),
    KeyFile = proplists:get_value(keyfile, Config),
    case CertFile =/= undefined andalso KeyFile =/= undefined of
        true ->
            case start_h3_server(CertFile, KeyFile) of
                {ok, ServerPid, Port} ->
                    Config1 = [{h3_server, ServerPid}, {server_port, Port} | Config],
                    maybe_start_shared_conn(Group, Port, Config1);
                {error, Reason} ->
                    ct:fail("Failed to start H3 server: ~p", [Reason])
            end;
        false ->
            {skip, "TLS certificates not available"}
    end;
init_per_group(_Group, Config) ->
    Config.

end_per_group(Group, Config) when
    Group =:= lifecycle;
    Group =:= requests;
    Group =:= multiplexing;
    Group =:= cancel;
    Group =:= timeout;
    Group =:= ping;
    Group =:= draining;
    Group =:= sys_callbacks;
    Group =:= wire_paths;
    Group =:= faults
->
    case proplists:get_value(shared_conn, Config) of
        undefined ->
            ok;
        ConnPid ->
            try
                nhttpc_h3_conn:stop(ConnPid)
            catch
                _:_ -> ok
            end
    end,
    nhttpc_test_server:stop(proplists:get_value(h3_server, Config)),
    ok;
end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(_TestCase, Config) ->
    Config.

end_per_testcase(_TestCase, _Config) ->
    ok.

%%%-----------------------------------------------------------------------------
%%% LIFECYCLE TESTS
%%%-----------------------------------------------------------------------------

h3_start_link(Config) ->
    Port = proplists:get_value(server_port, Config),
    Opts = conn_opts(Port),
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ?assert(is_pid(ConnPid)),
    ?assert(is_process_alive(ConnPid)),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 5000),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

h3_stop(Config) ->
    Port = proplists:get_value(server_port, Config),
    Opts = conn_opts(Port),
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 5000),
    ?assert(is_process_alive(ConnPid)),
    ok = nhttpc_h3_conn:stop(ConnPid),
    timer:sleep(100),
    ?assertNot(is_process_alive(ConnPid)),
    ok.

h3_connect_timeout(_Config) ->
    process_flag(trap_exit, true),
    Opts = #{
        host => <<"10.255.255.1">>,
        port => 44333,
        connect_timeout => 500,
        request_timeout => 5000,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    receive
        {'EXIT', ConnPid, {shutdown, _}} -> ok
    after 5000 ->
        ct:fail("Expected connect timeout EXIT")
    end,
    ?assertNot(is_process_alive(ConnPid)),
    process_flag(trap_exit, false),
    ok.

h3_connect_error(_Config) ->
    process_flag(trap_exit, true),
    Opts = #{
        host => <<"thishostdoesnotexist.invalid">>,
        port => 44333,
        connect_timeout => 2000,
        request_timeout => 5000,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    receive
        {'EXIT', ConnPid, {shutdown, _}} -> ok
    after 5000 ->
        ct:fail("Expected connect error EXIT")
    end,
    ?assertNot(is_process_alive(ConnPid)),
    process_flag(trap_exit, false),
    ok.

%% Start connection with pool_mgr to exercise notify_pool_ready path.
%% The mock pool manager receives gen_server:cast messages from the conn.
h3_pool_integration(Config) ->
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Opts = #{
        host => <<"127.0.0.1">>,
        port => Port,
        cacertfile => ca_file(),
        pool_mgr => MockMgr,
        connect_timeout => 5000,
        request_timeout => 30000,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    %% Verify that notify_pool_ready was called
    receive
        %% HTTP/3 reports no peer cap yet, so the pool applies its own ceiling.
        {mock_pool_mgr, {connection_ready, ConnPid, http3, undefined}} -> ok
    after 5000 ->
        ct:fail("Expected connection_ready notification from pool_mgr")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    MockMgr ! stop,
    ok.

%% Connection to a non-existent QUIC port exercises error notification
%% via notify_pool_error when the connection attempt fails.
h3_connection_error_paths(_Config) ->
    process_flag(trap_exit, true),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Opts = #{
        host => <<"127.0.0.1">>,
        port => 19999,
        pool_mgr => MockMgr,
        connect_timeout => 1000,
        request_timeout => 5000,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    %% Wait for the connection process to die
    receive
        {'EXIT', ConnPid, {shutdown, _}} -> ok
    after 5000 ->
        ct:fail("Expected connect error EXIT")
    end,
    %% Verify that notify_pool_error was called
    receive
        {mock_pool_mgr, {connection_error, ConnPid, _Reason}} -> ok
    after 5000 ->
        ct:fail("Expected connection_error notification from pool_mgr")
    end,
    MockMgr ! stop,
    process_flag(trap_exit, false),
    ok.

%%%-----------------------------------------------------------------------------
%%% REQUEST TESTS
%%%-----------------------------------------------------------------------------

h3_get_request(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{
        method => get,
        path => <<"/hello">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    ?assert(is_reference(Ref)),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(<<"Hello!">>, maps:get(body, Resp, <<>>))
    after 10000 ->
        ct:fail("No response received for GET /hello")
    end,
    ok.

h3_post_with_body(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Body = <<"test body content">>,
    Req = #{
        method => post,
        path => <<"/echo">>,
        headers => [{<<"content-type">>, <<"text/plain">>}],
        body => Body
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(Body, maps:get(body, Resp, <<>>))
    after 10000 ->
        ct:fail("No response received for POST /echo")
    end,
    ok.

h3_empty_body(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{
        method => get,
        path => <<"/empty">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(<<>>, maps:get(body, Resp, <<>>))
    after 10000 ->
        ct:fail("No response received for GET /empty")
    end,
    ok.

h3_invalid_body_is_rejected(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Refused = [
        {not_a_body, #{}, {invalid_request, invalid_body}},
        {[<<"improper">> | tail], #{}, {invalid_request, invalid_body}},
        {{stream, fun() -> fin end}, #{}, {invalid_request, invalid_body}},
        {<<>>, #{stream => #{upload => self()}}, {invalid_opts, stream_requires_http2}},
        {<<>>, #{stream => #{collect => true}}, {invalid_opts, stream_requires_http2}}
    ],
    lists:foreach(
        fun({Body, SendOpts, Reason}) ->
            Req = #{method => post, path => <<"/echo">>, headers => [], body => Body},
            {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self(), SendOpts),
            receive
                {nhttpc_error, ConnPid, Ref, Got} -> ?assertEqual({Body, Reason}, {Body, Got})
            after 10000 -> ct:fail("No answer for the body ~p", [Body])
            end
        end,
        Refused
    ),
    Get = #{method => get, path => <<"/empty">>, headers => []},
    {ok, GetRef} = nhttpc_h3_conn:send_async(ConnPid, Get, self()),
    receive
        {nhttpc_response, ConnPid, GetRef, {ok, Resp}} -> ?assertEqual(200, maps:get(status, Resp))
    after 10000 -> ct:fail("The connection did not serve a request after the refusals")
    end,
    ?assert(is_process_alive(ConnPid)),
    ok.

h3_multiple_sequential(Config) ->
    {ok, ConnPid} = get_conn(Config),
    lists:foreach(
        fun(N) ->
            Path = <<"/hello">>,
            Req = #{
                method => get,
                path => Path,
                headers => [],
                body => <<>>
            },
            {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
            receive
                {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
                    ?assertEqual(200, maps:get(status, Resp))
            after 10000 ->
                ct:fail("No response for sequential request ~p", [N])
            end
        end,
        lists:seq(1, 5)
    ),
    ok.

%% The 1300-byte position-dependent /large body spans multiple QUIC
%% reads, guarding the new {ok, Frame, Rest} | {more, N} decode/1
%% carry-over: any byte loss/dup/reorder fails the exact-body assert.
h3_large_response(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{
        method => get,
        path => <<"/large">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    ExpectedBody = <<<<(I rem 256)>> || I <- lists:seq(1, 1300)>>,
    ExpectedSize = byte_size(ExpectedBody),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(ExpectedSize, byte_size(maps:get(body, Resp, <<>>))),
            ?assertEqual(ExpectedBody, maps:get(body, Resp, <<>>))
    after 15000 ->
        ct:fail("No response received for GET /large")
    end,
    ok.

%%%-----------------------------------------------------------------------------
%%% MULTIPLEXING TESTS
%%%-----------------------------------------------------------------------------

h3_concurrent_requests(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Refs = lists:map(
        fun(_N) ->
            Req = #{
                method => get,
                path => <<"/hello">>,
                headers => [],
                body => <<>>
            },
            {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
            Ref
        end,
        lists:seq(1, 5)
    ),
    Responses = collect_responses(ConnPid, Refs, 15000),
    ?assertEqual(5, length(Responses)),
    lists:foreach(
        fun({_Ref, Resp}) ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(<<"Hello!">>, maps:get(body, Resp, <<>>))
        end,
        Responses
    ),
    ok.

%%%-----------------------------------------------------------------------------
%%% CANCEL TESTS
%%%-----------------------------------------------------------------------------

h3_cancel_unknown(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    FakeRef = make_ref(),
    ?assertEqual({error, not_found}, nhttpc_h3_conn:cancel(ConnPid, FakeRef)),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

h3_cancel_in_flight(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    Req = #{
        method => get,
        path => <<"/slow">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    timer:sleep(100),
    ?assertEqual(ok, nhttpc_h3_conn:cancel(ConnPid, Ref)),
    timer:sleep(500),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%%%-----------------------------------------------------------------------------
%%% TIMEOUT TESTS
%%%-----------------------------------------------------------------------------

h3_request_timeout(Config) ->
    Port = proplists:get_value(server_port, Config),
    Opts = #{
        host => <<"127.0.0.1">>,
        port => Port,
        cacertfile => ca_file(),
        connect_timeout => 5000,
        request_timeout => 500,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 5000),
    Req = #{
        method => get,
        path => <<"/slow">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({request, #{type := request_timeout}}, Reason)
    after 5000 ->
        ct:fail("Expected request timeout error")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%%%-----------------------------------------------------------------------------
%%% PING TESTS
%%%-----------------------------------------------------------------------------

h3_ping_ready(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    ?assertEqual(pong, nhttpc_h3_conn:ping(ConnPid, 5000)),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

h3_ping_after_stop(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    ok = nhttpc_h3_conn:stop(ConnPid),
    timer:sleep(100),
    Result = nhttpc_h3_conn:ping(ConnPid, 1000),
    ?assertMatch({error, _}, Result),
    ok.

%%%-----------------------------------------------------------------------------
%%% DRAINING TESTS
%%%-----------------------------------------------------------------------------

h3_draining_rejects_wait_ready(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    ConnPid ! {goaway_test, self()},
    timer:sleep(200),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% Put connection into draining state via sys:replace_state, then verify
%% that new send_async requests are rejected with a pool_draining error.
%% We first send a slow request to keep the draining loop alive (it exits
%% when there are no pending requests), then flip to draining and verify
%% that a second send is rejected.
h3_draining_send_rejected(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    %% Send a slow request so there is a pending in-flight request.
    %% This prevents the draining_loop from exiting immediately.
    SlowReq = #{
        method => get,
        path => <<"/slow">>,
        headers => [],
        body => <<>>
    },
    {ok, _SlowRef} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    %% Wait a moment for the request to be dispatched on a stream
    timer:sleep(200),
    %% Suspend, flip to draining state (goaway_received = true)
    sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        {draining, setelement(14, Data, true)}
    end),
    %% Enqueue a new send while the process is still suspended
    Req = #{
        method => get,
        path => <<"/hello">>,
        headers => [],
        body => <<>>
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    %% Resume: system_continue dispatches to enter_draining_loop
    sys:resume(ConnPid),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({pool, _}, Reason)
    after 5000 ->
        ct:fail("Expected pool_draining error for send in draining state")
    end,
    try
        nhttpc_h3_conn:stop(ConnPid)
    catch
        _:_ -> ok
    end,
    process_flag(trap_exit, false),
    ok.

%% Stop a connection that is in draining state.
%% Exercises the {stop, _From} clause in draining_loop.
h3_draining_stop(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    %% Send a slow request so there is a pending in-flight request.
    %% This keeps the draining loop alive long enough to receive stop.
    SlowReq = #{
        method => get,
        path => <<"/slow">>,
        headers => [],
        body => <<>>
    },
    {ok, _SlowRef} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    timer:sleep(200),
    %% Suspend, set goaway, enqueue stop, then resume into draining
    sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        {draining, setelement(14, Data, true)}
    end),
    ConnPid ! {stop, self()},
    sys:resume(ConnPid),
    %% Wait for the process to terminate
    receive
        {'EXIT', ConnPid, normal} -> ok
    after 5000 ->
        ct:fail("Expected draining connection to exit on stop")
    end,
    ?assertNot(is_process_alive(ConnPid)),
    process_flag(trap_exit, false),
    ok.

%%%-----------------------------------------------------------------------------
%%% SYS CALLBACK TESTS
%%%-----------------------------------------------------------------------------

h3_sys_get_state(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {status, ConnPid, _, _} = sys:get_status(ConnPid),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% Direct calls into the exported sys callbacks plus driving them through
%% sys. Covers system_get_state/1, system_code_change/4, format_status/1
%% (with sanitize_h3_data/1 + is_set/1 redaction) and system_terminate/4
%% for both a live ctx and an undefined ctx.
h3_sys_callbacks(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ready, RData} = State = sys:get_state(ConnPid),

    ?assertEqual({ok, State}, nhttpc_h3_conn:system_get_state(State)),
    ?assertEqual(
        {ok, State}, nhttpc_h3_conn:system_code_change(State, nhttpc_h3_conn, "0", [])
    ),

    Out = nhttpc_h3_conn:format_status(#{state => {ready, RData}}),
    #{state := {ready, San}} = Out,
    ?assert(is_map(San)),
    ?assertEqual(true, maps:get(ctx, San)),
    ?assertEqual(true, maps:get(socket, San)),
    ?assertEqual(http3, maps:get(protocol, San)),
    %% the raw opaque ctx must never leak into status output
    RawCtx = element(7, RData),
    ?assertNot(lists:member(RawCtx, maps:values(San))),

    Passthrough = #{other => value, log => []},
    ?assertEqual(Passthrough, nhttpc_h3_conn:format_status(Passthrough)),

    {Runner1, M1} = spawn_monitor(fun() ->
        nhttpc_h3_conn:system_terminate(shutdown, self(), [], {ready, RData})
    end),
    receive
        {'DOWN', M1, process, Runner1, shutdown} -> ok
    after 5000 -> ct:fail("system_terminate (live ctx) did not exit shutdown")
    end,

    {Runner2, M2} = spawn_monitor(fun() ->
        nhttpc_h3_conn:system_terminate(
            shutdown, self(), [], {ready, setelement(7, RData, undefined)}
        )
    end),
    receive
        {'DOWN', M2, process, Runner2, shutdown} -> ok
    after 5000 -> ct:fail("system_terminate (undefined ctx) did not exit shutdown")
    end,

    %% Drive system_code_change through sys as well.
    ok = sys:suspend(ConnPid),
    ok = sys:change_code(ConnPid, nhttpc_h3_conn, "0", []),
    ok = sys:resume(ConnPid),
    try
        nhttpc_h3_conn:stop(ConnPid)
    catch
        _:_ -> ok
    end,
    ok.

%% stop/1 on a process that never answers {stop, _} falls through to the
%% monitor timeout, demonitor and exit(Pid, kill).
h3_stop_kill(_Config) ->
    Pid = spawn(fun() ->
        receive
            never -> ok
        end
    end),
    MRef = monitor(process, Pid),
    ok = nhttpc_h3_conn:stop(Pid),
    receive
        {'DOWN', MRef, process, Pid, killed} -> ok
    after 7000 -> ct:fail("stop/1 did not kill an unresponsive process")
    end,
    ?assertNot(is_process_alive(Pid)),
    ok.

%% call/3 returns {error, timeout} when the connection cannot reply
%% within the deadline (suspended via sys).
h3_call_timeout(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    ok = sys:suspend(ConnPid),
    ?assertEqual({error, timeout}, nhttpc_h3_conn:ping(ConnPid, 50)),
    ok = sys:resume(ConnPid),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%%%-----------------------------------------------------------------------------
%%% WIRE PATH TESTS
%%%-----------------------------------------------------------------------------

%% Multi-frame streamed body: intermediate DATA frames arrive nofin,
%% the last one fin.
h3_stream_multi_frame(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{method => get, path => <<"/stream-multi">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(<<"part-one part-two part-three">>, maps:get(body, Resp, <<>>))
    after 10000 -> ct:fail("no /stream-multi response")
    end,
    ok.

%% Streamed body followed by trailers exercises the {trailers, _} event.
h3_stream_trailers(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{method => get, path => <<"/stream-trailers">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(<<"with-trailers">>, maps:get(body, Resp, <<>>)),
            Trailers = maps:get(trailers, Resp, []),
            ?assert(lists:keymember(<<"x-checksum">>, 1, Trailers))
    after 10000 -> ct:fail("no /stream-trailers response")
    end,
    ok.

%% Server aborts the request -> RST_STREAM -> stream reset delivered to
%% the caller as an error.
h3_stream_reset_abort(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{method => get, path => <<"/abort">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_error, ConnPid, Ref, _Reason} -> ok;
        {nhttpc_response, ConnPid, Ref, {error, _}} -> ok
    after 10000 -> ct:fail("no error for /abort")
    end,
    ok.

%% Handler raises -> server resets the stream -> caller gets an error.
h3_handler_crash(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{method => get, path => <<"/crash">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_error, ConnPid, Ref, _Reason} -> ok;
        {nhttpc_response, ConnPid, Ref, {error, _}} -> ok
    after 10000 -> ct:fail("no error for /crash")
    end,
    ok.

%%%-----------------------------------------------------------------------------
%%% FAULT LOOP TESTS
%%%-----------------------------------------------------------------------------

%% A server-initiated GOAWAY (via nhttp:drain) on an idle connection
%% drives the goaway event: notify the pool, update the ETS status, then
%% exit normal (no in-flight requests -> no close_all/RST coalescing race
%% with the subsequent CONNECTION_CLOSE datagram).
h3_goaway_drains(Config) ->
    process_flag(trap_exit, true),
    {Server, Port} = start_extra_server(h3_goaway_srv, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Tab = ets:new(h3_goaway_ets, [public, set]),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr, conn_ets => Tab},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    true = ets:insert(Tab, {ConnPid, undefined, ready, 1}),
    %% A request round-trip settles the connection so the subsequent
    %% GOAWAY datagram is processed deterministically (draining a brand
    %% new connection races handshake completion).
    HReq = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, HRef} = nhttpc_h3_conn:send_async(ConnPid, HReq, self()),
    receive
        {nhttpc_response, ConnPid, HRef, {ok, _}} -> ok
    after 10000 -> ct:fail("no /hello response before drain")
    end,
    CMRef = monitor(process, ConnPid),
    ok = nhttp:drain(Server),
    receive
        {mock_pool_mgr, {connection_draining, ConnPid}} -> ok
    after 6000 -> ct:fail("expected connection_draining from GOAWAY")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 8000 -> ct:fail("conn did not exit normal after GOAWAY")
    end,
    ?assertEqual(draining, ets:lookup_element(Tab, ConnPid, 3)),
    MockMgr ! stop,
    nhttpc_test_server:stop(Server),
    process_flag(trap_exit, false),
    ok.

%% Idle check fires while idle and past the deadline -> emit telemetry,
%% notify pool, exit normal.
h3_idle_close(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    CMRef = monitor(process, ConnPid),
    ok = sys:suspend(ConnPid),
    %% idle_timeout = 0 makes the deadline fire on the next check_idle
    %% regardless of a concurrent socket packet touching last_activity.
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        Old = erlang:monotonic_time(millisecond) - 1000000,
        D1 = setelement(18, Data, Old),
        D2 = setelement(17, D1, 0),
        {ready, D2}
    end),
    ok = sys:resume(ConnPid),
    ConnPid ! check_idle,
    receive
        {mock_pool_mgr, {connection_error, ConnPid, idle_timeout}} -> ok
    after 5000 -> ct:fail("expected idle_timeout pool error")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 5000 -> ct:fail("conn did not exit normal on idle")
    end,
    MockMgr ! stop,
    process_flag(trap_exit, false),
    ok.

%% Idle check fires before the deadline -> reschedule, connection stays
%% alive and keeps serving requests.
h3_idle_reschedule(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    ConnPid ! check_idle,
    Req = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, R}} ->
            ?assertEqual(200, maps:get(status, R))
    after 10000 -> ct:fail("no response after idle reschedule")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% idle_timeout => infinity exercises start_idle_checker/quic_idle_timeout
%% infinity clauses and idle_check_interval's catch-all clause.
h3_idle_infinity(Config) ->
    Port = proplists:get_value(server_port, Config),
    Opts = (conn_opts(Port))#{idle_timeout => infinity},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    ConnPid ! check_idle,
    Req = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, R}} ->
            ?assertEqual(200, maps:get(status, R))
    after 10000 -> ct:fail("no response with idle_timeout=infinity")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% Idle check fires while a request is in flight -> the pending arm just
%% clears the timer ref and keeps looping.
h3_idle_with_pending(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    ConnPid ! check_idle,
    receive
        {nhttpc_response, ConnPid, Ref, {ok, R}} ->
            ?assertEqual(200, maps:get(status, R))
    after 10000 -> ct:fail("no slow response after idle-with-pending")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% Parent (proc_lib parent) dies while a request is in flight -> the conn
%% fails all requests, closes the ctx and exits with the parent's reason.
h3_ready_exit_parent(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    Owner = spawn(fun() ->
        {ok, CP} = nhttpc_h3_conn:start_link(conn_opts(Port)),
        ok = nhttpc_h3_conn:wait_ready(CP, 10000),
        TestPid ! {conn, CP},
        receive
            die -> exit(kaboom)
        end
    end),
    OMRef = monitor(process, Owner),
    ConnPid =
        receive
            {conn, CP} -> CP
        after 12000 -> ct:fail("owner did not start conn")
        end,
    CMRef = monitor(process, ConnPid),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    Owner ! die,
    receive
        {nhttpc_error, ConnPid, Ref, {connection_died, kaboom}} -> ok
    after 5000 -> ct:fail("expected connection_died for in-flight request")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, kaboom} -> ok
    after 5000 -> ct:fail("conn did not exit with parent reason")
    end,
    receive
        {'DOWN', OMRef, process, Owner, kaboom} -> ok
    after 2000 -> ok
    end,
    process_flag(trap_exit, false),
    ok.

%% Benign 'EXIT' signals keep the ready loop alive; a non-benign one
%% fails all requests, notifies the pool and exits with that reason.
h3_ready_exit_signals(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    CMRef = monitor(process, ConnPid),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    Fake = spawn(fun() -> ok end),
    ConnPid ! {'EXIT', Fake, normal},
    ConnPid ! {'EXIT', Fake, shutdown},
    ConnPid ! {'EXIT', Fake, {shutdown, bye}},
    %% barrier: the three benign signals were processed, conn still alive
    {ready, _} = sys:get_state(ConnPid),
    ConnPid ! {'EXIT', Fake, boom},
    receive
        {nhttpc_error, ConnPid, Ref, {quic_closed, boom}} -> ok
    after 5000 -> ct:fail("expected quic_closed for in-flight request")
    end,
    receive
        {mock_pool_mgr, {connection_error, ConnPid, {quic_closed, boom}}} -> ok
    after 5000 -> ct:fail("expected pool connection_error")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, boom} -> ok
    after 5000 -> ct:fail("conn did not exit boom")
    end,
    MockMgr ! stop,
    process_flag(trap_exit, false),
    ok.

%% Drives the draining-loop message matrix: unified cancel, $call cancel,
%% wait_ready, ping, check_idle, a stray EXIT and a rejected send, then
%% lets the in-flight request complete so the loop exits normal.
h3_draining_message_matrix(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    CMRef = monitor(process, ConnPid),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, SlowRef} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    ok = sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        {draining, setelement(14, Data, true)}
    end),
    UCRef = make_ref(),
    ConnPid ! {'$nhttpc_cancel', UCRef, self()},
    _CancelP = spawn(fun() ->
        TestPid ! {cancel_result, nhttpc_h3_conn:cancel(ConnPid, make_ref())}
    end),
    _WaitP = spawn(fun() ->
        TestPid ! {wr_result, nhttpc_h3_conn:wait_ready(ConnPid, 4000)}
    end),
    _PingP = spawn(fun() ->
        TestPid ! {ping_result, nhttpc_h3_conn:ping(ConnPid, 4000)}
    end),
    ConnPid ! check_idle,
    Fake = spawn(fun() -> ok end),
    ConnPid ! {'EXIT', Fake, somenoise},
    {ok, RejRef} = nhttpc_h3_conn:send_async(
        ConnPid, #{method => get, path => <<"/hello">>, headers => [], body => <<>>}, self()
    ),
    ok = sys:resume(ConnPid),
    %% a system message in the draining loop hits its sys clause
    {draining, _} = sys:get_state(ConnPid),
    receive
        {'$nhttpc_cancel_ack', UCRef} -> ok
    after 5000 -> ct:fail("no unified cancel ack in draining")
    end,
    receive
        {cancel_result, CR} -> ?assertEqual({error, not_found}, CR)
    after 5000 -> ct:fail("no $call cancel result in draining")
    end,
    receive
        {wr_result, WR} -> ?assertEqual({error, draining}, WR)
    after 5000 -> ct:fail("no wait_ready result in draining")
    end,
    receive
        {ping_result, PR} -> ?assertEqual({error, draining}, PR)
    after 5000 -> ct:fail("no ping result in draining")
    end,
    receive
        {nhttpc_error, ConnPid, RejRef, _} -> ok
    after 5000 -> ct:fail("send not rejected in draining")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 8000 -> ct:fail("draining conn did not exit normal")
    end,
    receive
        {nhttpc_error, ConnPid, SlowRef, _} -> ok;
        {nhttpc_response, ConnPid, SlowRef, _} -> ok
    after 1000 -> ok
    end,
    MockMgr ! stop,
    process_flag(trap_exit, false),
    ok.

%% A request that times out while the connection is draining drives the
%% draining check_request_timeouts arm and the exit-when-empty path.
h3_draining_request_timeout(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    Opts = (conn_opts(Port))#{request_timeout => 300},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    CMRef = monitor(process, ConnPid),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    ok = sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        {draining, setelement(14, Data, true)}
    end),
    ok = sys:resume(ConnPid),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({request, #{type := request_timeout}}, Reason)
    after 5000 -> ct:fail("expected request timeout while draining")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 5000 -> ct:fail("draining conn did not exit after timeout")
    end,
    process_flag(trap_exit, false),
    ok.

%% normalize_host/1 list and IP-tuple clauses.
h3_host_variants(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, C1} = nhttpc_h3_conn:start_link((conn_opts(Port))#{host => "127.0.0.1"}),
    ok = nhttpc_h3_conn:wait_ready(C1, 10000),
    nhttpc_h3_conn:stop(C1),
    {ok, C2} = nhttpc_h3_conn:start_link((conn_opts(Port))#{host => {127, 0, 0, 1}}),
    ok = nhttpc_h3_conn:wait_ready(C2, 10000),
    nhttpc_h3_conn:stop(C2),
    ok.

%% port 443 takes the bare-authority init branch (no :port suffix).
h3_port_443_authority(_Config) ->
    process_flag(trap_exit, true),
    Opts = #{
        host => <<"10.255.255.1">>,
        port => 443,
        connect_timeout => 400,
        request_timeout => 5000,
        idle_timeout => 60000
    },
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    receive
        {'EXIT', ConnPid, {shutdown, _}} -> ok
    after 5000 -> ct:fail("expected connect failure on :443")
    end,
    ?assertNot(is_process_alive(ConnPid)),
    process_flag(trap_exit, false),
    ok.

%% Stream slots and conn_ets present: completion releases one live stream
%% slot and the GOAWAY draining path updates the status element.
h3_ets_tracking(Config) ->
    process_flag(trap_exit, true),
    {Server, Port} = start_extra_server(h3_ets_srv, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Tab = ets:new(h3_ets_track, [public, set]),
    Slots = nhttpc_stream_slots:new(),
    ok = nhttpc_stream_slots:set_cap(Slots, ?H3_SLOT_CAP),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr, conn_ets => Tab, stream_slots => Slots},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    true = ets:insert(Tab, {ConnPid, undefined, ready, Slots}),
    ok = nhttpc_stream_slots:reserve(Slots),
    ok = nhttpc_stream_slots:reserve(Slots),
    ok = nhttpc_stream_slots:reserve(Slots),
    Req = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, R}} ->
            ?assertEqual(200, maps:get(status, R))
    after 10000 -> ct:fail("no /hello response")
    end,
    {ready, _} = sys:get_state(ConnPid),
    ?assertEqual(2, nhttpc_stream_slots:live(Slots)),
    CMRef = monitor(process, ConnPid),
    ok = nhttp:drain(Server),
    receive
        {mock_pool_mgr, {connection_draining, ConnPid}} -> ok
    after 6000 -> ct:fail("no connection_draining for ets test")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 8000 -> ct:fail("ets conn did not exit normal")
    end,
    ?assertEqual(draining, ets:lookup_element(Tab, ConnPid, 3)),
    MockMgr ! stop,
    nhttpc_test_server:stop(Server),
    process_flag(trap_exit, false),
    ok.

%% conn_ets present but the row is missing / wrong table type: the ETS
%% helpers swallow the badarg and keep going.
h3_ets_badarg(Config) ->
    process_flag(trap_exit, true),
    {Server, Port} = start_extra_server(h3_ets_bad_srv, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    Tab = ets:new(h3_ets_bad, [public, bag]),
    Opts = (conn_opts(Port))#{pool_mgr => MockMgr, conn_ets => Tab},
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    Req = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, R}} ->
            ?assertEqual(200, maps:get(status, R))
    after 10000 -> ct:fail("no /hello response (ets badarg)")
    end,
    CMRef = monitor(process, ConnPid),
    ok = nhttp:drain(Server),
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 8000 -> ct:fail("ets-badarg conn did not exit normal")
    end,
    MockMgr ! stop,
    nhttpc_test_server:stop(Server),
    process_flag(trap_exit, false),
    ok.

%% Unified cancel ('$nhttpc_cancel') of an in-flight request in the
%% ready loop.
h3_ready_unified_cancel(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    ConnPid ! {'$nhttpc_cancel', Ref, self()},
    receive
        {'$nhttpc_cancel_ack', Ref} -> ok
    after 5000 -> ct:fail("no unified cancel ack in ready")
    end,
    ?assert(is_process_alive(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

%% Idle close on a pool-less connection takes the no-op
%% notify_pool_idle_close clause.
h3_idle_close_no_pool(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    CMRef = monitor(process, ConnPid),
    ok = sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        Old = erlang:monotonic_time(millisecond) - 1000000,
        {ready, setelement(17, setelement(18, Data, Old), 0)}
    end),
    ok = sys:resume(ConnPid),
    ConnPid ! check_idle,
    receive
        {'DOWN', CMRef, process, ConnPid, normal} -> ok
    after 5000 -> ct:fail("pool-less conn did not idle-close")
    end,
    process_flag(trap_exit, false),
    ok.

%% Parent dies while the connection is in the draining loop.
h3_draining_exit_parent(Config) ->
    process_flag(trap_exit, true),
    Port = proplists:get_value(server_port, Config),
    TestPid = self(),
    Owner = spawn(fun() ->
        {ok, CP} = nhttpc_h3_conn:start_link(conn_opts(Port)),
        ok = nhttpc_h3_conn:wait_ready(CP, 10000),
        TestPid ! {conn, CP},
        receive
            die -> exit(parent_gone)
        end
    end),
    OMRef = monitor(process, Owner),
    ConnPid =
        receive
            {conn, CP} -> CP
        after 12000 -> ct:fail("owner did not start conn")
        end,
    CMRef = monitor(process, ConnPid),
    SlowReq = #{method => get, path => <<"/slow">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, SlowReq, self()),
    {_, D} = sys:get_state(ConnPid),
    ?assert(map_size(element(12, D)) >= 1),
    ok = sys:suspend(ConnPid),
    sys:replace_state(ConnPid, fun({ready, Data}) ->
        {draining, setelement(14, Data, true)}
    end),
    ok = sys:resume(ConnPid),
    {draining, _} = sys:get_state(ConnPid),
    Owner ! die,
    receive
        {nhttpc_error, ConnPid, Ref, {connection_died, parent_gone}} -> ok
    after 5000 -> ct:fail("expected connection_died in draining")
    end,
    receive
        {'DOWN', CMRef, process, ConnPid, parent_gone} -> ok
    after 5000 -> ct:fail("draining conn did not exit with parent reason")
    end,
    receive
        {'DOWN', OMRef, process, Owner, parent_gone} -> ok
    after 2000 -> ok
    end,
    process_flag(trap_exit, false),
    ok.

%% Every DATA frame of the response is above 16384 octets.
h3_large_data_frames(Config) ->
    {ok, ConnPid} = get_conn(Config),
    Req = #{method => get, path => <<"/stream-big">>, headers => [], body => <<>>},
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Req, self()),
    Expected = iolist_to_binary([
        binary:copy(<<"a">>, 20000), binary:copy(<<"b">>, 20000), binary:copy(<<"c">>, 20000)
    ]),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp)),
            ?assertEqual(Expected, maps:get(body, Resp, <<>>))
    after 10000 -> ct:fail("no /stream-big response")
    end,
    ok.

%% nhttp answers a content-length above max_body_size with 413 and
%% STOP_SENDING(H3_NO_ERROR): a response, and the connection stays usable.
h3_body_above_limit_gets_413(Config) ->
    {ServerPid, Port} = start_extra_server(h3_conn_body_limit, Config, #{max_body_size => 1024}),
    {ok, ConnPid} = start_ready_conn(Port),
    Body = binary:copy(<<"x">>, 4096),
    Post = #{
        method => post,
        path => <<"/echo">>,
        headers => [{<<"content-length">>, <<"4096">>}],
        body => Body
    },
    {ok, PostRef} = nhttpc_h3_conn:send_async(ConnPid, Post, self()),
    receive
        {nhttpc_response, ConnPid, PostRef, {ok, PostResp}} ->
            ?assertEqual(413, maps:get(status, PostResp));
        {nhttpc_error, ConnPid, PostRef, PostReason} ->
            ct:fail("413 expected, got ~p", [PostReason])
    after 10000 -> ct:fail("no response to the oversized POST")
    end,
    Get = #{method => get, path => <<"/hello">>, headers => [], body => <<>>},
    {ok, GetRef} = nhttpc_h3_conn:send_async(ConnPid, Get, self()),
    receive
        {nhttpc_response, ConnPid, GetRef, {ok, GetResp}} ->
            ?assertEqual(200, maps:get(status, GetResp))
    after 10000 -> ct:fail("no response to the GET after the 413")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid),
    ok.

%%%-----------------------------------------------------------------------------
%%% RAW PEER TESTS
%%%-----------------------------------------------------------------------------

%% RFC 9114 Section 4.1.1: a cancel aborts the read of the response with
%% H3_REQUEST_CANCELLED.
h3_cancel_stops_response_stream(Config) ->
    {Peer, Port} = start_raw_peer(hold_response, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/held">>), self()),
    {request, StreamId, fin} = await_report(Peer, request),
    ok = nhttpc_h3_conn:cancel(ConnPid, Ref),
    ?assertEqual({stop_sending, StreamId, 16#010c}, await_report(Peer, stop_sending)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

h3_request_timeout_stops_response_stream(Config) ->
    {Peer, Port} = start_raw_peer(hold_response, Config),
    {ok, ConnPid} = nhttpc_h3_conn:start_link((conn_opts(Port))#{request_timeout => 300}),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/held">>), self()),
    {request, StreamId, fin} = await_report(Peer, request),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({request, #{type := request_timeout}}, Reason)
    after 5000 -> ct:fail("no request timeout")
    end,
    ?assertEqual({stop_sending, StreamId, 16#010c}, await_report(Peer, stop_sending)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% RFC 9114 Section 6.2: the client aborts the read of a stream of a
%% reserved type with H3_STREAM_CREATION_ERROR, and serves the request.
h3_reserved_uni_stream_is_stopped(Config) ->
    {Peer, Port} = start_raw_peer(reserved_uni, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/reserved">>), self()),
    {reserved_uni, UniId} = await_report(Peer, reserved_uni),
    ?assertEqual({stop_sending, UniId, 16#0103}, await_report(Peer, stop_sending)),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(200, maps:get(status, Resp))
    after 5000 -> ct:fail("no response next to the reserved stream")
    end,
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% RFC 9114 Section 6.1: a server-initiated bidi stream is a connection
%% error of type H3_STREAM_CREATION_ERROR.
h3_server_bidi_stream_closes_connection(Config) ->
    process_flag(trap_exit, true),
    {Peer, Port} = start_raw_peer(server_bidi, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {module, nquic_lib} = code:ensure_loaded(nquic_lib),
    1 = erlang:trace_pattern({nquic_lib, shutdown, 3}, true, [global]),
    1 = erlang:trace(ConnPid, true, [call]),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/bidi">>), self()),
    {server_bidi, _BidiId} = await_report(Peer, server_bidi),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertEqual({http3_error, {connection_error, h3_stream_creation_error}}, Reason)
    after 5000 -> ct:fail("the request was not failed")
    end,
    receive
        {trace, ConnPid, call, {nquic_lib, shutdown, [_Ctx, Code, _Phrase]}} ->
            ?assertEqual(16#0103, Code)
    after 5000 -> ct:fail("no CONNECTION_CLOSE from the client")
    end,
    receive
        {'EXIT', ConnPid, ExitReason} ->
            ?assertEqual({error, {h3_connection_error, h3_stream_creation_error}}, ExitReason)
    after 5000 -> ct:fail("the connection did not exit")
    end,
    ?assertEqual(connection_closed, await_report(Peer, connection_closed)),
    erlang:trace_pattern({nquic_lib, shutdown, 3}, false, [global]),
    nhttpc_h3_raw_peer:stop(Peer).

%% RFC 9114 Section 4.1: STOP_SENDING on the request stream does not make
%% the client discard the complete response, and the connection stays
%% usable.
h3_stop_sending_keeps_response(Config) ->
    {Peer, Port} = start_raw_peer(stop_then_respond, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    Post = #{
        method => post, path => <<"/upload">>, headers => [], body => binary:copy(<<"u">>, 30000)
    },
    {ok, PostRef} = nhttpc_h3_conn:send_async(ConnPid, Post, self()),
    {request, PostStream, nofin} = await_report(Peer, request),
    receive
        {nhttpc_response, ConnPid, PostRef, PostResult} ->
            ?assertMatch({ok, #{status := 200, body := <<"stopped">>}}, PostResult);
        {nhttpc_error, ConnPid, PostRef, PostReason} ->
            ct:fail("response discarded: ~p", [PostReason])
    after 5000 -> ct:fail("no response after STOP_SENDING")
    end,
    {ok, GetRef} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/after">>), self()),
    {request, GetStream, fin} = await_report(Peer, request),
    ?assertNotEqual(PostStream, GetStream),
    receive
        {nhttpc_response, ConnPid, GetRef, GetResult} ->
            ?assertMatch({ok, #{status := 200, body := <<"complete">>}}, GetResult)
    after 5000 -> ct:fail("no response on the same connection")
    end,
    ?assert(is_process_alive(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% A stream with a source body runs in stream mode. A cancel stops the
%% upload process while its iterator waits in a call, and resets the stream.
h3_cancel_stops_the_upload(Config) ->
    {Peer, Port} = start_raw_peer(hold_response, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    Test = self(),
    Gate = fun() ->
        Test ! {gate, self()},
        receive
            go -> fin
        end
    end,
    Req = #{method => post, path => <<"/upload">>, headers => [], body => {stream, Gate}},
    SendOpts = #{stream => #{collect => true, consume_initial => infinity}},
    {ok, Handle} = nhttpc_request:open_shared_stream({conn, ConnPid}, Req, 5000, SendOpts),
    Feeder =
        receive
            {gate, Pid} -> Pid
        after 5000 -> ct:fail("the iterator never ran")
        end,
    FeederMRef = monitor(process, Feeder),
    {request, StreamId, nofin} = await_report(Peer, request),
    ok = nhttpc:cancel(Handle),
    receive
        {'DOWN', FeederMRef, process, Feeder, _} -> ok
    after 5000 -> ct:fail("the cancel did not stop the upload process")
    end,
    ?assertEqual({stream_reset, StreamId, 16#010c}, await_report(Peer, stream_reset)),
    ?assertEqual(0, held_sends(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%%%-----------------------------------------------------------------------------
%%% BODIES ABOVE THE PEER WINDOW
%%%-----------------------------------------------------------------------------

%% nhttp gives each stream a window of 1048576 octets. A larger body waits
%% for credit in the connection process and arrives whole.
h3_pool_body_above_window(Config) ->
    {ServerPid, Port} = start_extra_server(
        h3_above_window_pool, Config, #{max_body_size => ?LARGE_BODY_LIMIT}
    ),
    PoolRef = h3_above_window_pool_ref,
    {ok, PoolSup} = nhttpc:start_link(PoolRef, #{
        host => <<"127.0.0.1">>,
        port => Port,
        versions => [http3],
        tls => #{cacertfile => ca_file()},
        size => 1,
        max_overflow => 0
    }),
    unlink(PoolSup),
    ok = nhttpc_pool:wait_ready(nhttpc_pool:manager(PoolRef), 15000),
    [
        ?assertEqual(digest(Body), echo({pool, PoolRef}, Port, Body))
     || Size <- ?ABOVE_WINDOW_SIZES, Body <- [pattern_body(Size, 0)]
    ],
    ok = stop_pool(PoolSup),
    nhttpc_test_server:stop(ServerPid).

h3_conn_body_above_window(Config) ->
    {ServerPid, Port} = start_extra_server(
        h3_above_window_conn, Config, #{max_body_size => ?LARGE_BODY_LIMIT}
    ),
    {ok, Conn} = nhttpc:open(
        #{host => <<"127.0.0.1">>, port => Port},
        #{versions => [http3], tls => #{cacertfile => ca_file()}}
    ),
    [
        ?assertEqual(digest(Body), echo({conn, Conn}, Port, Body))
     || Size <- ?ABOVE_WINDOW_SIZES, Body <- [pattern_body(Size, 0)]
    ],
    ok = nhttpc:close(Conn),
    nhttpc_test_server:stop(ServerPid).

%% Twenty bodies of 1048576 octets are above the connection window of
%% 16777216 octets. Every one waits its turn and arrives whole.
h3_bodies_above_conn_window(Config) ->
    {ServerPid, Port} = start_extra_server(h3_above_conn_window, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    Bodies = [pattern_body(1048576, Seed) || Seed <- lists:seq(1, 20)],
    Sent = [
        {Ref, Body}
     || Body <- Bodies, {ok, Ref} <- [nhttpc_h3_conn:send_async(ConnPid, echo_req(Body), self())]
    ],
    [?assertEqual(digest(Body), await_echo(ConnPid, Ref, 60000)) || {Ref, Body} <- Sent],
    ?assertEqual(0, held_sends(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

h3_small_request_while_body_waits(Config) ->
    {ServerPid, Port} = start_small_window_server(h3_small_while_waits, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, BigRef} = nhttpc_h3_conn:send_async(
        ConnPid, echo_req(pattern_body(16777216, 0)), self()
    ),
    ok = wait_until(fun() -> held_sends(ConnPid) > 0 end),
    {ok, GetRef} = nhttpc_h3_conn:send_async(ConnPid, get_req(<<"/hello">>), self()),
    receive
        {nhttpc_response, ConnPid, GetRef, {ok, GetResp}} ->
            ?assertEqual(200, maps:get(status, GetResp))
    after 10000 -> ct:fail("no response to the small request")
    end,
    ?assert(held_sends(ConnPid) > 0),
    receive
        {_, ConnPid, BigRef, Early} -> ct:fail("the held body ended early: ~p", [Early])
    after 0 -> ok
    end,
    ok = nhttpc_h3_conn:cancel(ConnPid, BigRef),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

h3_cancel_drops_held_body(Config) ->
    {ServerPid, Port} = start_small_window_server(h3_cancel_held, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(16777216, 0)), self()),
    ok = wait_until(fun() -> held_sends(ConnPid) > 0 end),
    ?assertEqual(ok, nhttpc_h3_conn:cancel(ConnPid, Ref)),
    ?assertEqual(0, held_sends(ConnPid)),
    ?assertEqual(200, get_status(ConnPid, <<"/hello">>)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

h3_request_timeout_drops_held_body(Config) ->
    {ServerPid, Port} = start_small_window_server(h3_timeout_held, Config),
    {ok, ConnPid} = nhttpc_h3_conn:start_link((conn_opts(Port))#{request_timeout => 500}),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(16777216, 0)), self()),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({request, #{type := request_timeout}}, Reason)
    after 5000 -> ct:fail("no request timeout")
    end,
    ?assertEqual(0, held_sends(ConnPid)),
    ?assertEqual(200, get_status(ConnPid, <<"/hello">>)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

h3_small_stream_window_peer(Config) ->
    {ServerPid, Port} = start_small_window_server(h3_small_window_echo, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    Body = pattern_body(65536, 0),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(Body), self()),
    ?assertEqual(digest(Body), await_echo(ConnPid, Ref, 30000)),
    ?assertEqual(0, held_sends(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

%% nhttp answers a content-length above max_body_size with 413 and
%% STOP_SENDING(H3_NO_ERROR) while most of the body still waits for credit.
h3_held_body_gets_413(Config) ->
    {ServerPid, Port} = start_extra_server(
        h3_held_body_limit, Config, #{max_body_size => 1048576}
    ),
    {ok, ConnPid} = start_ready_conn(Port),
    Post = #{
        method => post,
        path => <<"/echo">>,
        headers => [{<<"content-length">>, <<"2097152">>}],
        body => pattern_body(2097152, 0)
    },
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, Post, self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            ?assertEqual(413, maps:get(status, Resp));
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ct:fail("413 expected, got ~p", [Reason])
    after 10000 -> ct:fail("no response to the oversized POST")
    end,
    ok = wait_until(fun() -> held_sends(ConnPid) =:= 0 end),
    ?assertEqual(200, get_status(ConnPid, <<"/hello">>)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_test_server:stop(ServerPid).

%% RFC 9114 Section 4.1.2: a complete response with no STOP_SENDING reaches
%% the caller at once, and the client still sends the rest of the body and
%% FIN.
h3_early_response_keeps_sending(Config) ->
    {Peer, Port} = start_raw_peer(respond_early, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(2097152, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    receive
        {nhttpc_response, ConnPid, Ref, Result} ->
            ?assertMatch({ok, #{status := 200, body := <<"early">>}}, Result);
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ct:fail("early response lost: ~p", [Reason])
    after 5000 -> ct:fail("no early response")
    end,
    ?assertEqual({body_end, StreamId, 2097152}, await_report(Peer, body_end)),
    ok = wait_until(fun() -> held_sends(ConnPid) =:= 0 end),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% A body that outlives its response keeps the request deadline. A peer
%% that never reads it gets RESET_STREAM(H3_REQUEST_CANCELLED) at that
%% deadline, and the connection holds nothing for the stream.
h3_body_after_response_meets_deadline(Config) ->
    {Peer, Port} = start_raw_peer(respond_unread, Config),
    {ok, ConnPid} = nhttpc_h3_conn:start_link((conn_opts(Port))#{request_timeout => 500}),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(4194304, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    receive
        {nhttpc_response, ConnPid, Ref, Result} ->
            ?assertMatch({ok, #{status := 200, body := <<"early">>}}, Result);
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ct:fail("early response lost: ~p", [Reason])
    after 5000 -> ct:fail("no early response")
    end,
    ?assert(held_sends(ConnPid) > 0),
    ?assertEqual({stream_reset, StreamId, 16#010c}, await_report(Peer, stream_reset)),
    ?assertEqual(0, held_sends(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% A stream whose body outlives its response stays open, and the peer
%% counts it against MAX_STREAMS. The pool slot stays taken until the reset
%% at the request deadline ends the stream.
h3_body_after_response_holds_the_slot(Config) ->
    {Peer, Port} = start_raw_peer(respond_unread, Config),
    {ConnPid, Slots} = start_slotted_conn(Port, 1000),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(4194304, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    ?assertMatch({ok, #{status := 200}}, await_result(ConnPid, Ref)),
    ?assert(held_sends(ConnPid) > 0),
    ?assertEqual(1, nhttpc_stream_slots:live(Slots)),
    ?assertEqual({stream_reset, StreamId, 16#010c}, await_report(Peer, stream_reset)),
    ?assertEqual(0, nhttpc_stream_slots:live(Slots)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

h3_body_end_after_response_frees_the_slot(Config) ->
    {Peer, Port} = start_raw_peer(respond_early, Config),
    {ConnPid, Slots} = start_slotted_conn(Port, 30000),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(2097152, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    ?assertMatch({ok, #{status := 200}}, await_result(ConnPid, Ref)),
    ?assertEqual({body_end, StreamId, 2097152}, await_report(Peer, body_end)),
    ok = wait_until(fun() -> held_sends(ConnPid) =:= 0 end),
    ?assertEqual(0, nhttpc_stream_slots:live(Slots)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%% A body that ends after its response gives the slot back after the caller
%% checked in, so the connection tells the pool, which can then serve a
%% queued checkout at once.
h3_body_end_after_response_tells_the_pool(Config) ->
    {Peer, Port} = start_raw_peer(respond_early, Config),
    TestPid = self(),
    MockMgr = spawn_link(fun() -> mock_pool_mgr_loop(TestPid) end),
    {ConnPid, Slots} = start_slotted_conn(Port, 30000, #{pool_mgr => MockMgr}),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(2097152, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    ?assertMatch({ok, #{status := 200}}, await_result(ConnPid, Ref)),
    ?assertEqual({body_end, StreamId, 2097152}, await_report(Peer, body_end)),
    receive
        {mock_pool_mgr, {stream_released, ConnPid}} -> ok
    after 3000 -> ct:fail("the pool did not hear of the freed slot")
    end,
    ?assertEqual(0, nhttpc_stream_slots:live(Slots)),
    nhttpc_h3_conn:stop(ConnPid),
    MockMgr ! stop,
    nhttpc_h3_raw_peer:stop(Peer).

%% A peer whose SETTINGS come after five seconds is still inside a connect
%% budget of eight, so `nhttpc:open/2` waits for it.
h3_open_waits_for_late_settings(Config) ->
    {Peer, Port} = start_raw_peer({delay_settings, 5500}, Config),
    Opts = #{
        versions => [http3],
        tls => #{cacertfile => ca_file()},
        timeouts => #{connect => 8000}
    },
    Result = nhttpc:open(#{host => <<"127.0.0.1">>, port => Port}, Opts),
    ?assertMatch({ok, #{version := http3}}, Result),
    {ok, Conn} = Result,
    ok = nhttpc:close(Conn),
    nhttpc_h3_raw_peer:stop(Peer).

start_slotted_conn(Port, RequestTimeout) ->
    start_slotted_conn(Port, RequestTimeout, #{}).

start_slotted_conn(Port, RequestTimeout, Extra) ->
    Slots = nhttpc_stream_slots:new(),
    ok = nhttpc_stream_slots:set_cap(Slots, ?H3_SLOT_CAP),
    Opts = maps:merge(
        (conn_opts(Port))#{request_timeout => RequestTimeout, stream_slots => Slots}, Extra
    ),
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    ok = nhttpc_stream_slots:reserve(Slots),
    {ConnPid, Slots}.

await_result(ConnPid, Ref) ->
    receive
        {nhttpc_response, ConnPid, Ref, Result} -> Result;
        {nhttpc_error, ConnPid, Ref, Reason} -> {error, Reason}
    after 5000 -> ct:fail("no response")
    end.

%% A peer that resets the response while body octets wait fails the
%% request, and the client resets its send side at once instead of
%% holding the body until the deadline.
h3_peer_reset_stops_held_body(Config) ->
    {Peer, Port} = start_raw_peer(reset_unread, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, echo_req(pattern_body(4194304, 0)), self()),
    {request, StreamId, nofin} = await_report(Peer, request),
    receive
        {nhttpc_error, ConnPid, Ref, Reason} ->
            ?assertMatch({http3_error, {stream_reset, _}}, Reason)
    after 5000 -> ct:fail("the reset did not fail the request")
    end,
    ?assertEqual({stream_reset, StreamId, 16#010c}, await_report(Peer, stream_reset)),
    ?assertEqual(0, held_sends(ConnPid)),
    nhttpc_h3_conn:stop(ConnPid),
    nhttpc_h3_raw_peer:stop(Peer).

%%%-----------------------------------------------------------------------------
%%% INTERNAL HELPERS
%%%-----------------------------------------------------------------------------

%% A period of 251 octets does not divide the DATA frame payload of 16384
%% octets, so frames that arrive out of order change the digest.
pattern_body(Size, Seed) ->
    Period = <<<<((I + Seed) rem 251)>> || I <- lists:seq(0, 250)>>,
    Whole = binary:copy(Period, Size div 251 + 1),
    binary:part(Whole, 0, Size).

digest(Body) ->
    {byte_size(Body), erlang:md5(Body)}.

echo_req(Body) ->
    #{method => post, path => <<"/echo">>, headers => [], body => Body}.

echo(Via, Port, Body) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/echo">>,
    Opts = #{
        via => Via,
        versions => [http3],
        tls => #{cacertfile => ca_file()},
        timeouts => #{request => 60000}
    },
    case nhttpc:post(Url, Body, Opts) of
        {ok, #{status := 200, body := Echo}} -> digest(Echo);
        {ok, #{status := Status}} -> {status, Status};
        {error, _} = Error -> Error
    end.

await_echo(ConnPid, Ref, Timeout) ->
    receive
        {nhttpc_response, ConnPid, Ref, {ok, #{status := 200, body := Echo}}} -> digest(Echo);
        {nhttpc_response, ConnPid, Ref, {ok, #{status := Status}}} -> {status, Status};
        {nhttpc_error, ConnPid, Ref, Reason} -> {error, Reason}
    after Timeout ->
        ct:fail("no echo within ~p ms", [Timeout])
    end.

get_status(ConnPid, Path) ->
    {ok, Ref} = nhttpc_h3_conn:send_async(ConnPid, get_req(Path), self()),
    receive
        {nhttpc_response, ConnPid, Ref, {ok, #{status := Status}}} -> Status;
        {nhttpc_error, ConnPid, Ref, Reason} -> {error, Reason}
    after 10000 ->
        ct:fail("no response to GET ~s", [Path])
    end.

held_sends(ConnPid) ->
    #{state := {_, #{held_sends := Held}}} =
        nhttpc_h3_conn:format_status(#{state => sys:get_state(ConnPid)}),
    Held.

wait_until(Check) ->
    wait_until(Check, 50).

wait_until(_Check, 0) ->
    {error, condition_never_held};
wait_until(Check, Tries) ->
    case Check() of
        true ->
            ok;
        false ->
            timer:sleep(100),
            wait_until(Check, Tries - 1)
    end.

%% A listener whose peers may send 1000 octets on a request stream before
%% the listener reads them.
start_small_window_server(Name, Config) ->
    start_extra_server(Name, Config, #{
        max_body_size => ?LARGE_BODY_LIMIT,
        quic => #{transport => #{initial_max_stream_data_bidi_remote => 1000}}
    }).

stop_pool(PoolSup) ->
    MRef = monitor(process, PoolSup),
    exit(PoolSup, shutdown),
    receive
        {'DOWN', MRef, process, PoolSup, _} -> ok
    after 5000 ->
        ct:fail("the pool did not stop")
    end.

find_project_root(Dir) ->
    RebarConfig = filename:join(Dir, "rebar.config"),
    case filelib:is_file(RebarConfig) of
        true ->
            Dir;
        false ->
            Parent = filename:dirname(Dir),
            case Parent =:= Dir of
                true -> ".";
                false -> find_project_root(Parent)
            end
    end.

maybe_start_shared_conn(Group, Port, Config) when
    Group =:= requests;
    Group =:= multiplexing;
    Group =:= wire_paths
->
    {ok, ConnPid} = start_ready_conn(Port),
    unlink(ConnPid),
    [{shared_conn, ConnPid} | Config];
maybe_start_shared_conn(_Group, _Port, Config) ->
    Config.

get_conn(Config) ->
    case proplists:get_value(shared_conn, Config) of
        undefined ->
            Port = proplists:get_value(server_port, Config),
            start_ready_conn(Port);
        ConnPid ->
            {ok, ConnPid}
    end.

ca_file() ->
    filename:join([code:lib_dir(nhttpc), "test", "conf", "ca.pem"]).

conn_opts(Port) ->
    #{
        host => <<"127.0.0.1">>,
        port => Port,
        cacertfile => ca_file(),
        connect_timeout => 5000,
        request_timeout => 30000,
        idle_timeout => 60000
    }.

start_ready_conn(Port) ->
    Opts = conn_opts(Port),
    {ok, ConnPid} = nhttpc_h3_conn:start_link(Opts),
    ok = nhttpc_h3_conn:wait_ready(ConnPid, 10000),
    {ok, ConnPid}.

%% Regression: the client must read the server's control + QPACK
%% unidirectional streams that the connect-time handshake buffered, so
%% peer SETTINGS are applied. Field offsets track #h3_data (h3_conn at
%% 9) and the nhttp_h3 conn record (settings_received at 6,
%% peer_control_stream at 8).
h3_ingests_server_settings(Config) ->
    Port = proplists:get_value(server_port, Config),
    {ok, ConnPid} = start_ready_conn(Port),
    {ready, Data} = sys:get_state(ConnPid),
    H3Conn = element(9, Data),
    ?assertEqual(true, element(6, H3Conn)),
    ?assertNotEqual(undefined, element(8, H3Conn)),
    nhttpc_h3_conn:stop(ConnPid),
    ok.

start_h3_server(CertFile, KeyFile) ->
    ServerOpts = #{
        port => 0,
        versions => [http3],
        tls => #{certfile => CertFile, keyfile => KeyFile},
        handler => nhttpc_h3_test_handler
    },
    case nhttp:start_link(h3_conn_test, ServerOpts) of
        {ok, ServerPid} ->
            unlink(ServerPid),
            {ok, Port} = nhttp:get_port(ServerPid),
            {ok, ServerPid, Port};
        {error, Reason} ->
            {error, Reason}
    end.

%% A dedicated server (own registered name) for tests that drain it,
%% so the shared group server keeps accepting new connections.
start_extra_server(Name, Config) ->
    start_extra_server(Name, Config, #{}).

start_extra_server(Name, Config, ExtraOpts) ->
    CertFile = proplists:get_value(certfile, Config),
    KeyFile = proplists:get_value(keyfile, Config),
    ServerOpts = ExtraOpts#{
        port => 0,
        versions => [http3],
        tls => #{certfile => CertFile, keyfile => KeyFile},
        handler => nhttpc_h3_test_handler
    },
    {ok, ServerPid} = nhttp:start_link(Name, ServerOpts),
    unlink(ServerPid),
    {ok, Port} = nhttp:get_port(ServerPid),
    {ServerPid, Port}.

collect_responses(_ConnPid, [], _Timeout) ->
    [];
collect_responses(ConnPid, Refs, Timeout) ->
    collect_responses(ConnPid, Refs, Timeout, []).

collect_responses(_ConnPid, [], _Timeout, Acc) ->
    lists:reverse(Acc);
collect_responses(ConnPid, Refs, Timeout, Acc) ->
    receive
        {nhttpc_response, ConnPid, Ref, {ok, Resp}} ->
            case lists:member(Ref, Refs) of
                true ->
                    RemainingRefs = lists:delete(Ref, Refs),
                    collect_responses(ConnPid, RemainingRefs, Timeout, [{Ref, Resp} | Acc]);
                false ->
                    collect_responses(ConnPid, Refs, Timeout, Acc)
            end
    after Timeout ->
        ct:fail("Timed out waiting for ~p responses", [length(Refs)])
    end.

%% Mock pool manager process. Receives gen_server:cast messages (which arrive
%% as {'$gen_cast', Msg}) and forwards them to the test process for assertions.
mock_pool_mgr_loop(TestPid) ->
    receive
        {'$gen_cast', Msg} ->
            TestPid ! {mock_pool_mgr, Msg},
            mock_pool_mgr_loop(TestPid);
        stop ->
            ok;
        _Other ->
            mock_pool_mgr_loop(TestPid)
    end.

start_raw_peer(Mode, Config) ->
    CertFile = proplists:get_value(certfile, Config),
    KeyFile = proplists:get_value(keyfile, Config),
    {ok, Peer, Port} = nhttpc_h3_raw_peer:start(CertFile, KeyFile, Mode),
    {Peer, Port}.

get_req(Path) ->
    #{method => get, path => Path, headers => [], body => <<>>}.

%% The next report of the raw peer whose tag is Tag. Reports with other
%% tags stay out of the way.
await_report(Peer, Tag) ->
    receive
        {nhttpc_h3_raw_peer, Peer, Report} when element(1, Report) =:= Tag; Report =:= Tag ->
            Report
    after 3000 ->
        ct:fail("raw peer did not report ~p", [Tag])
    end.
