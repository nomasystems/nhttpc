%%%-----------------------------------------------------------------------------
%%% @doc Coverage of the public API surface in `nhttpc.erl` that the
%%% topical suites do not exercise: default-opts arities, the
%%% `host_to_binary/1` clauses, the WS option folds + tls_to_ssl_opts,
%%% the `ws_connect_error` mapping, and the kill-after-timeout fall
%%% back branches in `cancel/1` / `close/1`.
%%%
%%% The kill-after-timeout cases construct fake handles / connection
%%% maps that point at a process which deliberately ignores the cancel
%%% protocol. They take ~5 s of wall-clock each (5 s wait + 1 s drain),
%%% but exercise the only paths in `nhttpc:cancel/1` / `nhttpc:close/1`
%%% that fire after the cooperative ack times out.
%%% @end
%%%-----------------------------------------------------------------------------
-module(nhttpc_public_api_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([
    all/0,
    suite/0,
    groups/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_group/2,
    end_per_group/2
]).

-export([
    request_default_opts_arity/1,
    convenience_put_default_opts/1,
    convenience_url_error_propagates/1,
    open_normalize_error_propagates/1,
    open_host_string_input/1,
    open_host_ip_tuple_input/1,
    open_to_unreachable_drains_exit_signals/1,
    open_from_trapping_caller_preserves_flag/1,
    request_invalid_opts_returns_error/1,
    request_invalid_url_in_request_returns_error/1,
    send_invalid_opts_returns_error/1,
    send_invalid_url_in_request_returns_error/1,
    stream_invalid_opts_returns_error/1,
    stream_invalid_url_in_request_returns_error/1,
    stream_via_not_oneshot_returns_error/1,
    stream_with_body_to_returns_error/1,
    await_returns_request_timeout/1,
    await_returns_worker_error/1,
    await_skips_done_drain_when_absent/1,
    await_response_returns_request_timeout/1,
    await_response_returns_connection_down/1,
    child_spec_normalizes_pool_opts/1,
    child_spec_invalid_opts_raises/1,
    start_link_invalid_opts_returns_error/1,
    stop_with_invalid_opts_returns_error/1,
    ws_send_to_request_handle_returns_invalid/1,
    ws_send_to_dead_ws_returns_closed/1,
    ws_open_invalid_uri_maps_to_invalid_request/1,
    ws_open_unexpected_status_maps_to_protocol_error/1,
    ws_open_connect_error_maps_to_connect_error/1,
    ws_open_runs_full_option_fold/1,
    cancel_unresponsive_worker_kills_after_timeout/1,
    cancel_unresponsive_ws_kills_after_timeout/1,
    cancel_dead_ws_handle_is_noop/1,
    close_unresponsive_connection_kills_after_timeout/1,
    h3_oneshot_without_tls_option_fails/1,
    h3_oneshot_with_test_ca_succeeds/1,
    h3_oneshot_hostname_mismatch_fails/1,
    h3_open_without_tls_option_fails/1,
    h3_open_with_test_ca_succeeds/1,
    h3_open_hostname_mismatch_fails/1,
    h3_tls_keys_quic_cannot_honor_are_refused/1,
    h3_oneshot_falls_back_to_tcp/1,
    h3_open_falls_back_to_tcp/1,
    oneshot_tcp_connect_counts_against_request/1,
    h3_oneshot_fallback_keeps_request_deadline/1,
    oneshot_tcp_offers_only_versions/1,
    h3_oneshot_fallback_offers_only_tcp_versions/1,
    oneshot_cleartext_http2_uses_prior_knowledge/1,
    oneshot_negotiated_http1_outside_versions_fails/1,
    oneshot_negotiated_h2_outside_versions_fails/1,
    oneshot_stream_negotiated_outside_versions_fails/1
]).

%%%-----------------------------------------------------------------------------
%%% CT BOILERPLATE
%%%-----------------------------------------------------------------------------

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        {group, public_api},
        {group, http3_tls},
        {group, slow_kill}
    ].

groups() ->
    [
        {public_api, [sequence], [
            request_default_opts_arity,
            convenience_put_default_opts,
            convenience_url_error_propagates,
            open_normalize_error_propagates,
            open_host_string_input,
            open_host_ip_tuple_input,
            open_to_unreachable_drains_exit_signals,
            open_from_trapping_caller_preserves_flag,
            request_invalid_opts_returns_error,
            request_invalid_url_in_request_returns_error,
            send_invalid_opts_returns_error,
            send_invalid_url_in_request_returns_error,
            stream_invalid_opts_returns_error,
            stream_invalid_url_in_request_returns_error,
            stream_via_not_oneshot_returns_error,
            stream_with_body_to_returns_error,
            await_returns_request_timeout,
            await_returns_worker_error,
            await_skips_done_drain_when_absent,
            await_response_returns_request_timeout,
            await_response_returns_connection_down,
            child_spec_normalizes_pool_opts,
            child_spec_invalid_opts_raises,
            start_link_invalid_opts_returns_error,
            stop_with_invalid_opts_returns_error,
            ws_send_to_request_handle_returns_invalid,
            ws_send_to_dead_ws_returns_closed,
            ws_open_invalid_uri_maps_to_invalid_request,
            ws_open_unexpected_status_maps_to_protocol_error,
            ws_open_connect_error_maps_to_connect_error,
            ws_open_runs_full_option_fold,
            cancel_dead_ws_handle_is_noop
        ]},
        {http3_tls, [sequence], [
            h3_oneshot_without_tls_option_fails,
            h3_oneshot_with_test_ca_succeeds,
            h3_oneshot_hostname_mismatch_fails,
            h3_open_without_tls_option_fails,
            h3_open_with_test_ca_succeeds,
            h3_open_hostname_mismatch_fails,
            h3_tls_keys_quic_cannot_honor_are_refused,
            h3_oneshot_falls_back_to_tcp,
            h3_open_falls_back_to_tcp,
            oneshot_tcp_connect_counts_against_request,
            h3_oneshot_fallback_keeps_request_deadline,
            oneshot_tcp_offers_only_versions,
            h3_oneshot_fallback_offers_only_tcp_versions,
            oneshot_cleartext_http2_uses_prior_knowledge,
            oneshot_negotiated_http1_outside_versions_fails,
            oneshot_negotiated_h2_outside_versions_fails,
            oneshot_stream_negotiated_outside_versions_fails
        ]},
        {slow_kill, [sequence], [
            cancel_unresponsive_worker_kills_after_timeout,
            cancel_unresponsive_ws_kills_after_timeout,
            close_unresponsive_connection_kills_after_timeout
        ]}
    ].

init_per_suite(Config) ->
    application:ensure_all_started(ssl),
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(public_api, Config) ->
    case
        nhttp:start_link(public_api_h1, #{
            port => 0,
            handler => nhttp_test_handler,
            protocols => [http1_1]
        })
    of
        {ok, ServerPid} ->
            unlink(ServerPid),
            {ok, Port} = nhttp:get_port(ServerPid),
            ResponderPort = start_unexpected_status_responder(),
            [
                {server_pid, ServerPid},
                {server_port, Port},
                {responder_port, ResponderPort}
                | Config
            ];
        {error, Reason} ->
            ct:fail("Failed to start H1 server: ~p", [Reason])
    end;
init_per_group(http3_tls, Config) ->
    Conf = filename:join([code:lib_dir(nhttpc), "test", "conf"]),
    {ok, H3Pid} = nhttp:start_link(public_api_h3, #{
        port => 0,
        handler => nhttpc_h3_test_handler,
        versions => [http3],
        tls => #{
            certfile => filename:join(Conf, "server.pem"),
            keyfile => filename:join(Conf, "server.key")
        }
    }),
    unlink(H3Pid),
    {ok, H3Port} = nhttp:get_port(H3Pid),
    {ok, H2Pid} = nhttp:start_link(public_api_h2_only, #{
        port => 0,
        handler => nhttp_test_handler,
        protocols => [http2, http1_1],
        tls => #{
            certfile => filename:join(Conf, "server.pem"),
            keyfile => filename:join(Conf, "server.key")
        }
    }),
    unlink(H2Pid),
    {ok, H2Port} = nhttp:get_port(H2Pid),
    {ok, H1Pid} = nhttp:start_link(public_api_h1_tls, #{
        port => 0,
        handler => nhttp_test_handler,
        versions => [http1_1],
        tls => #{
            certfile => filename:join(Conf, "server.pem"),
            keyfile => filename:join(Conf, "server.key")
        }
    }),
    unlink(H1Pid),
    {ok, H1Port} = nhttp:get_port(H1Pid),
    {ok, H2cPid} = nhttp:start_link(public_api_h2c, #{
        port => 0,
        handler => nhttp_test_handler,
        versions => [http2]
    }),
    unlink(H2cPid),
    {ok, H2cPort} = nhttp:get_port(H2cPid),
    [
        {h3_pid, H3Pid},
        {h3_port, H3Port},
        {h2_pid, H2Pid},
        {h2_port, H2Port},
        {h1_pid, H1Pid},
        {h1_port, H1Port},
        {h2c_pid, H2cPid},
        {h2c_port, H2cPort},
        {ca_file, filename:join(Conf, "ca.pem")}
        | Config
    ];
init_per_group(_Group, Config) ->
    Config.

end_per_group(public_api, Config) ->
    nhttpc_test_server:stop(proplists:get_value(server_pid, Config)),
    ok;
end_per_group(http3_tls, Config) ->
    nhttpc_test_server:stop(?config(h1_pid, Config)),
    nhttpc_test_server:stop(?config(h2c_pid, Config)),
    nhttpc_test_server:stop(?config(h2_pid, Config)),
    nhttpc_test_server:stop(?config(h3_pid, Config));
end_per_group(_Group, _Config) ->
    ok.

%%%-----------------------------------------------------------------------------
%%% PUBLIC API TESTS
%%%-----------------------------------------------------------------------------

request_default_opts_arity(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    {ok, #{status := 200}} = nhttpc:request(Req),
    ok.

convenience_put_default_opts(Config) ->
    Port = ?config(server_port, Config),
    {ok, #{status := 200, body := Body}} =
        nhttpc:put(url(Port, <<"/upload/echo">>), <<"hello">>),
    ?assertMatch(<<"Received: 5 bytes", _/binary>>, Body),
    ok.

convenience_url_error_propagates(_Config) ->
    Result = nhttpc:get(<<"not-a-url">>),
    ?assertMatch({error, {invalid_request, _}}, Result),
    ok.

open_normalize_error_propagates(_Config) ->
    Target = #{host => <<"127.0.0.1">>, port => 1},
    Result = nhttpc:open(Target, #{unknown_opt => true}),
    ?assertMatch({error, {invalid_opts, _}}, Result),
    ok.

open_host_string_input(Config) ->
    Port = ?config(server_port, Config),
    Target = #{host => "127.0.0.1", port => Port},
    {ok, Conn} = nhttpc:open(Target, #{versions => [http1_1]}),
    ?assertMatch(#{pid := _, version := http1_1}, Conn),
    ok = nhttpc:close(Conn),
    ok.

open_host_ip_tuple_input(Config) ->
    Port = ?config(server_port, Config),
    Target = #{host => {127, 0, 0, 1}, port => Port},
    {ok, Conn} = nhttpc:open(Target, #{versions => [http1_1]}),
    ?assertMatch(#{pid := _}, Conn),
    ok = nhttpc:close(Conn),
    ok.

open_to_unreachable_drains_exit_signals(_Config) ->
    Target = #{host => <<"127.0.0.1">>, port => unused_port()},
    %% trap_exit is set inside do_open and restored on exit; our trap_exit
    %% state should not change.
    PrevTrap = process_flag(trap_exit, false),
    Result = nhttpc:open(Target, #{
        versions => [http1_1],
        timeouts => #{connect => 200}
    }),
    ?assertMatch({error, {connect_error, _}}, Result),
    process_flag(trap_exit, PrevTrap),
    ok.

open_from_trapping_caller_preserves_flag(_Config) ->
    PrevTrap = process_flag(trap_exit, true),
    Target = #{host => <<"127.0.0.1">>, port => unused_port()},
    Result = nhttpc:open(Target, #{
        versions => [http1_1],
        timeouts => #{connect => 200}
    }),
    ?assertMatch({error, {connect_error, _}}, Result),
    ?assertEqual(true, process_flag(trap_exit, PrevTrap)),
    ok.

request_invalid_opts_returns_error(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    Result = nhttpc:request(Req, #{nope => true}),
    ?assertMatch({error, {invalid_opts, _}}, Result),
    ok.

request_invalid_url_in_request_returns_error(_Config) ->
    BadReq = #{method => get, url => <<"not-a-url">>},
    Result = nhttpc:request(BadReq, #{}),
    ?assertMatch({error, {invalid_request, _}}, Result),
    ok.

send_invalid_opts_returns_error(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    Result = nhttpc:send(Req, #{nope => true}),
    ?assertMatch({error, {invalid_opts, _}}, Result),
    ok.

send_invalid_url_in_request_returns_error(_Config) ->
    BadReq = #{method => get, url => <<"not-a-url">>},
    Result = nhttpc:send(BadReq, #{}),
    ?assertMatch({error, {invalid_request, _}}, Result),
    ok.

stream_invalid_opts_returns_error(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    Result = nhttpc:stream(Req, #{nope => true}),
    ?assertMatch({error, {invalid_opts, _}}, Result),
    ok.

stream_invalid_url_in_request_returns_error(_Config) ->
    BadReq = #{method => get, url => <<"not-a-url">>},
    Result = nhttpc:stream(BadReq, #{}),
    ?assertMatch({error, {invalid_request, _}}, Result),
    ok.

stream_via_not_oneshot_returns_error(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    Result = nhttpc:stream(Req, #{via => {pool, fake}}),
    ?assertEqual({error, {connect_error, pool_not_found}}, Result),
    ok.

stream_with_body_to_returns_error(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/echo">>)),
    Result = nhttpc:stream(Req, #{body_to => {file, "/tmp/x"}}),
    ?assertEqual({error, {invalid_opts, body_to_on_stream}}, Result),
    ok.

await_returns_request_timeout(Config) ->
    Port = ?config(server_port, Config),
    {ok, Req} = nhttpc:url(get, url(Port, <<"/slow/2000">>)),
    {ok, Handle} = nhttpc:send(Req),
    Result = nhttpc:await(Handle, 50),
    ?assertMatch({error, {timeout, request}}, Result),
    ok = nhttpc:cancel(Handle),
    ok.

await_returns_worker_error(_Config) ->
    {ok, Req} = nhttpc:url(get, <<"http://127.0.0.1:1/echo">>),
    {ok, Handle} = nhttpc:send(Req, #{timeouts => #{connect => 200}}),
    Result = nhttpc:await(Handle, 5000),
    ?assertMatch({error, _}, Result),
    ok.

await_skips_done_drain_when_absent(_Config) ->
    Self = self(),
    Handle = nhttpc_handle:new(Self, make_ref(), request),
    Self ! {nhttpc, Handle, {response, #{status => 200, headers => [], body => <<>>}}},
    {ok, _} = nhttpc:await(Handle, 100),
    receive
        {nhttpc, Handle, _} = M -> ct:fail({unexpected, M})
    after 0 ->
        ok
    end.

await_response_returns_request_timeout(_Config) ->
    Pid = spawn(fun ignore_loop/0),
    Result = nhttpc:await_response(Pid, make_ref(), 100),
    ?assertEqual({error, {timeout, request}}, Result),
    exit(Pid, kill),
    ok.

await_response_returns_connection_down(_Config) ->
    Pid = spawn(fun ignore_loop/0),
    Self = self(),
    Watcher = spawn(fun() ->
        Result = nhttpc:await_response(Pid, make_ref(), 5000),
        Self ! {result, Result}
    end),
    timer:sleep(50),
    exit(Pid, killed_by_test),
    receive
        {result, Result} ->
            ?assertMatch({error, _}, Result)
    after 5000 ->
        exit(Watcher, kill),
        ct:fail("await_response did not return")
    end,
    ok.

child_spec_normalizes_pool_opts(Config) ->
    Port = ?config(server_port, Config),
    Spec = nhttpc:child_spec(
        public_api_pool_for_child_spec,
        #{host => <<"127.0.0.1">>, port => Port, size => 1}
    ),
    ?assertMatch(#{id := _, start := {_, _, _}}, Spec),
    ok.

child_spec_invalid_opts_raises(_Config) ->
    ?assertError(
        {invalid_opts, _},
        nhttpc:child_spec(public_api_bad_pool, #{nope => true})
    ),
    ok.

start_link_invalid_opts_returns_error(_Config) ->
    Result = nhttpc:start_link(public_api_bad_start_pool, #{nope => true}),
    ?assertMatch({error, {invalid_opts, _}}, Result),
    ok.

stop_with_invalid_opts_returns_error(Config) ->
    Port = ?config(server_port, Config),
    PoolRef = public_api_stop_invalid,
    {ok, Sup} = nhttpc:start_link(PoolRef, #{
        host => <<"127.0.0.1">>, port => Port, size => 1, versions => [http1_1]
    }),
    unlink(Sup),
    Result = nhttpc:stop(PoolRef, #{drain_timeout => 1000}),
    ?assertEqual({error, {invalid_opts, drain_timeout_without_drain}}, Result),
    ok = nhttpc:stop(PoolRef),
    ok.

ws_send_to_request_handle_returns_invalid(_Config) ->
    FakeRequest = nhttpc_handle:new(self(), make_ref(), request),
    Result = nhttpc:ws_send(FakeRequest, {text, <<"x">>}),
    ?assertMatch({error, {invalid_request, _}}, Result),
    ok.

ws_send_to_dead_ws_returns_closed(_Config) ->
    Dead = spawn(fun() -> ok end),
    wait_for_exit(Dead, 1000),
    Handle = nhttpc_handle:new(Dead, make_ref(), ws),
    Result = nhttpc:ws_send(Handle, {text, <<"x">>}),
    ?assertMatch({error, _}, Result),
    ok.

ws_open_invalid_uri_maps_to_invalid_request(_Config) ->
    Result = nhttpc:ws_open(<<"not-a-uri">>, #{}),
    ?assertEqual({error, {invalid_request, invalid_ws_uri}}, Result),
    ok.

ws_open_unexpected_status_maps_to_protocol_error(Config) ->
    Port = ?config(responder_port, Config),
    Url = ws_url(Port, <<"/">>),
    Result = nhttpc:ws_open(Url, #{
        timeouts => #{connect => 1000, idle => 5000}
    }),
    ?assertMatch({error, {protocol_error, http1_1, {unexpected_status, _}}}, Result),
    ok.

ws_open_connect_error_maps_to_connect_error(_Config) ->
    Url = ws_url(unused_port(), <<"/">>),
    Result = nhttpc:ws_open(Url, #{
        timeouts => #{connect => 200}
    }),
    ?assertMatch({error, {connect_error, _}}, Result),
    ok.

ws_open_runs_full_option_fold(_Config) ->
    %% All option folders execute even if connect ultimately fails. The
    %% connect failure is not the assertion — running the fold is.
    Url = ws_url(unused_port(), <<"/">>),
    Result = nhttpc:ws_open(Url, #{
        timeouts => #{connect => 200, idle => 5000},
        headers => [{<<"x-test">>, <<"1">>}],
        ws => #{
            subprotocols => [<<"chat">>],
            ping_interval => 30000
        },
        tls => #{
            verify => verify_none,
            cacerts => [],
            cacertfile => "/dev/null",
            certfile => "/dev/null",
            keyfile => "/dev/null",
            server_name_indication => disable,
            versions => ['tlsv1.3'],
            alpn_advertised_protocols => [<<"http/1.1">>],
            extra => [{depth, 5}]
        }
    }),
    ?assertMatch({error, _}, Result),
    ok.

cancel_dead_ws_handle_is_noop(_Config) ->
    Dead = spawn(fun() -> ok end),
    wait_for_exit(Dead, 1000),
    Handle = nhttpc_handle:new(Dead, make_ref(), ws),
    ok = nhttpc:cancel(Handle),
    ok.

%%%-----------------------------------------------------------------------------
%%% SLOW KILL TESTS
%%%-----------------------------------------------------------------------------

cancel_unresponsive_worker_kills_after_timeout(_Config) ->
    Pid = spawn(fun ignore_loop/0),
    Handle = nhttpc_handle:new(Pid, make_ref(), request),
    T0 = erlang:monotonic_time(millisecond),
    ok = nhttpc:cancel(Handle),
    Elapsed = erlang:monotonic_time(millisecond) - T0,
    ?assert(Elapsed >= 4500, {elapsed, Elapsed}),
    ?assertNot(is_process_alive(Pid)),
    ok.

cancel_unresponsive_ws_kills_after_timeout(_Config) ->
    Pid = spawn(fun ignore_loop/0),
    Handle = nhttpc_handle:new(Pid, make_ref(), ws),
    T0 = erlang:monotonic_time(millisecond),
    ok = nhttpc:cancel(Handle),
    Elapsed = erlang:monotonic_time(millisecond) - T0,
    ?assert(Elapsed >= 4500, {elapsed, Elapsed}),
    ?assertNot(is_process_alive(Pid)),
    ok.

close_unresponsive_connection_kills_after_timeout(_Config) ->
    Pid = spawn(fun ignore_loop/0),
    Conn = #{pid => Pid, version => http1_1, peer => {{127, 0, 0, 1}, 1}},
    T0 = erlang:monotonic_time(millisecond),
    ok = nhttpc:close(Conn),
    Elapsed = erlang:monotonic_time(millisecond) - T0,
    ?assert(Elapsed >= 4500, {elapsed, Elapsed}),
    ?assertNot(is_process_alive(Pid)),
    ok.

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

url(Port, Path) ->
    PortBin = integer_to_binary(Port),
    <<"http://127.0.0.1:", PortBin/binary, Path/binary>>.

ws_url(Port, Path) ->
    PortBin = integer_to_binary(Port),
    <<"ws://127.0.0.1:", PortBin/binary, Path/binary>>.

unused_port() ->
    {ok, Sock} = gen_tcp:listen(0, [{reuseaddr, true}]),
    {ok, Port} = inet:port(Sock),
    gen_tcp:close(Sock),
    Port.

ignore_loop() ->
    receive
        _Anything -> ignore_loop()
    end.

wait_for_exit(Pid, Timeout) ->
    MRef = monitor(process, Pid),
    receive
        {'DOWN', MRef, process, _, _} -> ok
    after Timeout ->
        erlang:demonitor(MRef, [flush]),
        error(process_did_not_exit)
    end.

start_unexpected_status_responder() ->
    Self = self(),
    Pid = spawn(fun() ->
        {ok, LSock} = gen_tcp:listen(0, [
            binary, {reuseaddr, true}, {active, false}, {packet, raw}
        ]),
        {ok, Port} = inet:port(LSock),
        Self ! {responder_port, self(), Port},
        responder_loop(LSock)
    end),
    receive
        {responder_port, Pid, Port} -> Port
    after 5000 ->
        error(responder_did_not_start)
    end.

responder_loop(LSock) ->
    case gen_tcp:accept(LSock, infinity) of
        {ok, Sock} ->
            _ = inet:setopts(Sock, [{active, false}]),
            _ =
                (try
                    gen_tcp:recv(Sock, 0, 200)
                catch
                    _:_ -> ok
                end),
            Body = <<"not a websocket">>,
            BodySize = integer_to_binary(byte_size(Body)),
            Resp = [
                <<"HTTP/1.1 200 OK\r\n">>,
                <<"Content-Type: text/plain\r\n">>,
                <<"Content-Length: ">>,
                BodySize,
                <<"\r\n\r\n">>,
                Body
            ],
            _ = gen_tcp:send(Sock, Resp),
            _ = gen_tcp:close(Sock),
            responder_loop(LSock);
        {error, _} ->
            ok
    end.

%%%-----------------------------------------------------------------------------
%%% HTTP/3 TLS
%%%-----------------------------------------------------------------------------

h3_oneshot_without_tls_option_fails(Config) ->
    ?assertEqual({error, {connect_error, closed}}, h3_get(<<"127.0.0.1">>, Config, #{})).

h3_oneshot_with_test_ca_succeeds(Config) ->
    ?assertMatch({ok, #{status := 200}}, h3_get(<<"127.0.0.1">>, Config, test_ca(Config))).

h3_oneshot_hostname_mismatch_fails(Config) ->
    ?assertEqual(
        {error, {connect_error, closed}}, h3_get(<<"127.0.0.2">>, Config, test_ca(Config))
    ).

h3_open_without_tls_option_fails(Config) ->
    ?assertEqual(
        {error, {connect_error, {connection_died, {shutdown, closed}}}},
        h3_open(<<"127.0.0.1">>, Config, #{})
    ).

h3_open_with_test_ca_succeeds(Config) ->
    {ok, Conn} = h3_open(<<"127.0.0.1">>, Config, test_ca(Config)),
    ?assertMatch(#{version := http3}, Conn),
    ok = nhttpc:close(Conn).

h3_open_hostname_mismatch_fails(Config) ->
    ?assertEqual(
        {error, {connect_error, {connection_died, {shutdown, closed}}}},
        h3_open(<<"127.0.0.2">>, Config, test_ca(Config))
    ).

h3_tls_keys_quic_cannot_honor_are_refused(Config) ->
    Refused = [
        {certfile, "client.pem"},
        {keyfile, "client.key"},
        {certs_keys, []},
        {server_name_indication, disable},
        {wildcard_hostname, false},
        {supported_groups, [x25519]},
        {extra, [{depth, 2}]}
    ],
    Url = h3_url(<<"127.0.0.1">>, ?config(h3_port, Config)),
    PoolOpts = #{host => <<"127.0.0.1">>, port => ?config(h3_port, Config)},
    lists:foreach(
        fun({Key, Value}) ->
            Opts = #{versions => [http2, http3], tls => #{Key => Value}},
            Expected = {error, {invalid_opts, {http3_tls_option, Key}}},
            ?assertEqual(Expected, nhttpc:get(Url, Opts)),
            ?assertEqual(Expected, nhttpc_opts:normalize_pool(maps:merge(PoolOpts, Opts)))
        end,
        Refused
    ),
    Passed = #{
        versions => [http3],
        tls => #{
            cacertfile => ?config(ca_file, Config),
            versions => ['tlsv1.3'],
            alpn_advertised_protocols => [<<"h2">>],
            extra => []
        }
    },
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, Passed#{timeouts => h3_timeouts()})).

h3_oneshot_falls_back_to_tcp(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h2_port, Config)))/binary, "/echo">>,
    Opts = (test_ca(Config))#{versions => [http3, http2], timeouts => fallback_timeouts()},
    {Micros, Result} = timer:tc(nhttpc, get, [Url, Opts]),
    ct:log("oneshot fallback took ~b ms", [Micros div 1000]),
    ?assertMatch({ok, #{status := 200}}, Result),
    {ok, Req} = nhttpc:url(get, Url),
    {ok, Handle} = nhttpc:send(Req, Opts),
    ?assertMatch({ok, #{status := 200}}, nhttpc:await(Handle, 5000)).

h3_open_falls_back_to_tcp(Config) ->
    Target = #{host => <<"127.0.0.1">>, port => ?config(h2_port, Config)},
    Opts = (test_ca(Config))#{versions => [http3, http2], timeouts => fallback_timeouts()},
    {Micros, Result} = timer:tc(nhttpc, open, [Target, Opts]),
    ct:log("open fallback took ~b ms", [Micros div 1000]),
    {ok, Conn} = Result,
    ?assertMatch(#{version := http2}, Conn),
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h2_port, Config)))/binary, "/echo">>,
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, Opts#{via => {conn, Conn}})),
    ok = nhttpc:close(Conn).

%% The TCP exchange of a oneshot request gets the request time that its
%% connect left, so a slow TLS handshake does not stretch the request.
oneshot_tcp_connect_counts_against_request(Config) ->
    {Relay, Port} = start_slow_relay(?config(h2_port, Config), 1500),
    Url = <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/slow/1000">>,
    Opts = (test_ca(Config))#{versions => [http2], timeouts => #{request => 2000}},
    {Micros, Result} = timer:tc(nhttpc, get, [Url, Opts]),
    ct:log("oneshot over a slow handshake took ~b ms", [Micros div 1000]),
    stop_relay(Relay),
    ?assertEqual({error, {timeout, request}}, Result),
    ?assert(Micros div 1000 < 2500).

%% A fallback to TCP spends only what is left of the request time after
%% the QUIC connect, its TCP connect included.
h3_oneshot_fallback_keeps_request_deadline(Config) ->
    {Relay, Port} = start_slow_relay(?config(h2_port, Config), 2000),
    Url = <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/slow/3500">>,
    Opts = (test_ca(Config))#{
        versions => [http3, http2], timeouts => #{connect => 1000, request => 5000}
    },
    {Micros, Result} = timer:tc(nhttpc, get, [Url, Opts]),
    ct:log("oneshot fallback over a slow handshake took ~b ms", [Micros div 1000]),
    stop_relay(Relay),
    ?assertEqual({error, {timeout, request}}, Result),
    ?assert(Micros div 1000 < 5500).

%% A oneshot request over TLS offers only the versions of `versions` in
%% ALPN, so an origin that serves HTTP/1.1 only does not get HTTP/1.1.
oneshot_tcp_offers_only_versions(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h1_port, Config)))/binary, "/echo">>,
    Opts = (test_ca(Config))#{versions => [http2], timeouts => fallback_timeouts()},
    ?assertMatch(
        {error, {tls_error, {tls_alert, {no_application_protocol, _}}}}, nhttpc:get(Url, Opts)
    ).

%% The TCP fallback of a oneshot request offers only the TCP versions of
%% `versions`.
h3_oneshot_fallback_offers_only_tcp_versions(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h1_port, Config)))/binary, "/echo">>,
    Opts = (test_ca(Config))#{versions => [http3, http2], timeouts => fallback_timeouts()},
    ?assertMatch(
        {error, {tls_error, {tls_alert, {no_application_protocol, _}}}}, nhttpc:get(Url, Opts)
    ).

%% Without TLS there is no ALPN, so `versions` alone picks the protocol: a
%% oneshot request that allows HTTP/2 only speaks it with prior knowledge.
oneshot_cleartext_http2_uses_prior_knowledge(Config) ->
    Url = <<"http://127.0.0.1:", (integer_to_binary(?config(h2c_port, Config)))/binary, "/echo">>,
    Opts = #{versions => [http2], timeouts => fallback_timeouts()},
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, Opts)).

%% An explicit ALPN offer can hold a protocol that `versions` leaves out. The
%% server can then select it, and the client cannot speak another protocol
%% on that connection, so the request fails.
oneshot_negotiated_http1_outside_versions_fails(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h1_port, Config)))/binary, "/echo">>,
    ?assertEqual(
        {error, {tls_error, {handshake, {alpn, {protocol_not_allowed, <<"http/1.1">>}}}}},
        nhttpc:get(Url, alpn_override_opts([http2], Config))
    ).

oneshot_negotiated_h2_outside_versions_fails(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h2_port, Config)))/binary, "/echo">>,
    ?assertEqual(
        {error, {tls_error, {handshake, {alpn, {protocol_not_allowed, <<"h2">>}}}}},
        nhttpc:get(Url, alpn_override_opts([http1_1], Config))
    ).

oneshot_stream_negotiated_outside_versions_fails(Config) ->
    Url = <<"https://127.0.0.1:", (integer_to_binary(?config(h1_port, Config)))/binary, "/echo">>,
    {ok, Req} = nhttpc:url(get, Url),
    {ok, Handle} = nhttpc:stream(Req, alpn_override_opts([http2], Config)),
    receive
        {nhttpc, Handle, {error, Reason}} ->
            ?assertEqual(
                {tls_error, {handshake, {alpn, {protocol_not_allowed, <<"http/1.1">>}}}}, Reason
            );
        {nhttpc, Handle, Event} ->
            ct:fail("stream event before the error: ~p", [Event])
    after 5000 -> ct:fail("the stream did not fail")
    end.

alpn_override_opts(Versions, Config) ->
    #{
        versions => Versions,
        tls => #{
            cacertfile => ?config(ca_file, Config),
            alpn_advertised_protocols => [<<"h2">>, <<"http/1.1">>]
        },
        timeouts => fallback_timeouts()
    }.

%% A TCP relay to TargetPort that holds each connection for DelayMs before
%% it forwards an octet, so a TLS handshake through it takes that long.
start_slow_relay(TargetPort, DelayMs) ->
    Owner = self(),
    Relay = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
        {ok, Port} = inet:port(Listen),
        Owner ! {relay_port, self(), Port},
        relay_accept(Listen, TargetPort, DelayMs)
    end),
    receive
        {relay_port, Relay, Port} -> {Relay, Port}
    after 5000 -> ct:fail("the relay did not start")
    end.

relay_accept(Listen, TargetPort, DelayMs) ->
    {ok, Client} = gen_tcp:accept(Listen),
    timer:sleep(DelayMs),
    {ok, Server} = gen_tcp:connect({127, 0, 0, 1}, TargetPort, [binary, {active, true}]),
    ok = inet:setopts(Client, [{active, true}]),
    ok = relay_loop(Client, Server),
    relay_accept(Listen, TargetPort, DelayMs).

relay_loop(Client, Server) ->
    receive
        {tcp, Client, Data} ->
            relay_send(gen_tcp:send(Server, Data), Client, Server);
        {tcp, Server, Data} ->
            relay_send(gen_tcp:send(Client, Data), Client, Server);
        {tcp_closed, _Socket} ->
            relay_close(Client, Server)
    end.

relay_send(ok, Client, Server) ->
    relay_loop(Client, Server);
relay_send({error, _}, Client, Server) ->
    relay_close(Client, Server).

relay_close(Client, Server) ->
    ok = gen_tcp:close(Client),
    ok = gen_tcp:close(Server).

stop_relay(Relay) ->
    MRef = monitor(process, Relay),
    exit(Relay, kill),
    receive
        {'DOWN', MRef, process, Relay, _} -> ok
    end.

fallback_timeouts() ->
    #{connect => 1000, request => 5000}.

h3_get(Host, Config, Extra) ->
    Url = h3_url(Host, ?config(h3_port, Config)),
    nhttpc:get(Url, Extra#{versions => [http3], timeouts => h3_timeouts()}).

h3_open(Host, Config, Extra) ->
    nhttpc:open(
        #{host => Host, port => ?config(h3_port, Config)},
        Extra#{versions => [http3], timeouts => h3_timeouts()}
    ).

h3_url(Host, Port) ->
    <<"https://", Host/binary, ":", (integer_to_binary(Port))/binary, "/hello">>.

h3_timeouts() ->
    #{connect => 2000, request => 5000}.

test_ca(Config) ->
    #{tls => #{cacertfile => ?config(ca_file, Config)}}.
