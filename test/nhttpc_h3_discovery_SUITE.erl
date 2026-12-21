-module(nhttpc_h3_discovery_SUITE).

-moduledoc """
HTTP/3 endpoint discovery in a pool with `http3 => alt_svc`, whose
`versions` puts `http3` first, with a TCP version after it.

The server is one nhttp listener for HTTP/1.1, HTTP/2 and HTTP/3. With
`port => 0` its TCP and UDP ports differ, and it advertises
`h3=":<udp port>"` on every TCP response. The `/alt-svc` route of
`nhttp_test_handler` overrides the field and reports the version, the
authority and the `alt-used` field of each request.

A fresh alternative moves the pool to QUIC: one QUIC connection opens
next to the TCP connections, and the TCP connections retire one at a
time after it is ready. The cases wait on the connection table of the
pool for the end of the move. A pool with
`max_streams_per_connection => N` drains its connection when the Nth
stream opens and opens the replacement at once. The cases that must see
a new connection without a move use that.

Every case but one starts the server on one port number for TCP and UDP,
so a pool that connected with QUIC before any `Alt-Svc` would succeed and
the case would see it. `advertised_alternative_moves_the_pool_to_quic`
takes two ports, so the alternative is on another port than the origin.
""".

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([
    all/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2
]).

-export([
    first_connection_uses_tcp/1,
    advertised_alternative_moves_the_pool_to_quic/1,
    every_connection_moves_to_quic/1,
    grown_pack_pool_moves_every_connection/1,
    alternative_on_another_host_is_ignored/1,
    stale_alternative_is_ignored/1,
    clear_keeps_the_quic_connections/1,
    expired_alternative_keeps_the_quic_connections/1,
    quic_connect_failure_is_sticky/1,
    empty_pool_forgets_the_quic_failure/1,
    misdirected_request_on_quic_is_sticky/1,
    misdirected_request_moves_the_pool_back_to_tcp/1,
    http1_connection_reads_alt_svc/1,
    busy_http1_connection_retires_at_checkin/1,
    alt_svc_on_quic_is_authoritative/1,
    tcp_connect_failure_keeps_discovery/1
]).

-define(WAIT_MS, 5000).
-define(POLL_MS, 10).

all() ->
    [
        first_connection_uses_tcp,
        advertised_alternative_moves_the_pool_to_quic,
        every_connection_moves_to_quic,
        grown_pack_pool_moves_every_connection,
        alternative_on_another_host_is_ignored,
        stale_alternative_is_ignored,
        clear_keeps_the_quic_connections,
        expired_alternative_keeps_the_quic_connections,
        quic_connect_failure_is_sticky,
        empty_pool_forgets_the_quic_failure,
        misdirected_request_on_quic_is_sticky,
        misdirected_request_moves_the_pool_back_to_tcp,
        http1_connection_reads_alt_svc,
        busy_http1_connection_retires_at_checkin,
        alt_svc_on_quic_is_authoritative,
        tcp_connect_failure_keeps_discovery
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(ssl),
    {ok, _} = application:ensure_all_started(telemetry),
    Conf = filename:join([code:lib_dir(nhttpc), "test", "conf"]),
    [
        {certfile, filename:join(Conf, "server.pem")},
        {keyfile, filename:join(Conf, "server.key")},
        {cacertfile, filename:join(Conf, "ca.pem")}
        | Config
    ].

end_per_suite(_Config) ->
    ok.

init_per_testcase(advertised_alternative_moves_the_pool_to_quic, Config) ->
    {Server, TcpPort, QuicPort} = start_server(0, Config),
    [{server, Server}, {tcp_port, TcpPort}, {quic_port, QuicPort} | Config];
init_per_testcase(grown_pack_pool_moves_every_connection, Config) ->
    Extra = #{h2_settings => #{max_concurrent_streams => 1}},
    {Server, TcpPort, QuicPort} = start_server(free_port(), Extra, Config),
    [{server, Server}, {tcp_port, TcpPort}, {quic_port, QuicPort} | Config];
init_per_testcase(_Case, Config) ->
    {Server, TcpPort, QuicPort} = start_server(free_port(), Config),
    [{server, Server}, {tcp_port, TcpPort}, {quic_port, QuicPort} | Config].

end_per_testcase(_Case, Config) ->
    _ = nhttpc_pool_sup:stop(discovery_pool),
    ok = detach_capture(lists:member(nhttpc_log_capture, logger:get_handler_ids())),
    ok = stop_server(?config(server, Config)).

%%%-----------------------------------------------------------------------------
%%% CASES
%%%-----------------------------------------------------------------------------

first_connection_uses_tcp(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertEqual({http2, authority(TcpPort), <<"none">>}, probe(TcpPort, [])).

advertised_alternative_moves_the_pool_to_quic(Config) ->
    TcpPort = ?config(tcp_port, Config),
    QuicPort = ?config(quic_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    ?assertEqual(
        {http3, authority(TcpPort), authority(QuicPort)},
        probe(TcpPort, [])
    ).

every_connection_moves_to_quic(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{size => 3, stream_selection => spread}, Config),
    ok = wait_until(fun() -> length(connections(http2)) =:= 3 end),
    Mgr = nhttpc_pool:manager(discovery_pool),
    1 = erlang:trace(Mgr, true, [send, 'receive']),
    Loader = start_loader(TcpPort),
    ok = wait_moved(http3, 3),
    Results = stop_loader(Loader),
    1 = erlang:trace(Mgr, false, [send, 'receive']),
    ?assertEqual([], [R || R <- Results, R =/= ok]),
    ?assertMatch([_, _ | _], Results),
    ?assertEqual([], back_to_back_retires(move_events(Mgr))),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])).

grown_pack_pool_moves_every_connection(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{size => 3}, Config),
    Slow = <<"https://127.0.0.1:", (integer_to_binary(TcpPort))/binary, "/slow/300">>,
    Callers = [
        spawn_monitor(fun() -> exit(nhttpc:get(Slow, #{via => {pool, discovery_pool}})) end)
     || _ <- lists:seq(1, 3)
    ],
    ?assertEqual([200, 200, 200], [slow_status(Caller) || Caller <- Callers]),
    ok = wait_moved(http3, 3).

alternative_on_another_host_is_ignored(Config) ->
    TcpPort = ?config(tcp_port, Config),
    QuicPort = ?config(quic_port, Config),
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    Value = <<"h3=\"localhost:", (integer_to_binary(QuicPort))/binary, "\"">>,
    ?assertMatch({http2, _, _}, probe(TcpPort, [{<<"value">>, Value}])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [{<<"value">>, Value}])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [{<<"value">>, Value}])).

stale_alternative_is_ignored(Config) ->
    TcpPort = ?config(tcp_port, Config),
    Params = [
        {<<"value">>, h3_value(?config(quic_port, Config), <<"; ma=60">>)}, {<<"age">>, <<"60">>}
    ],
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, Params)),
    ?assertMatch({http2, _, _}, probe(TcpPort, Params)),
    ?assertMatch({http2, _, _}, probe(TcpPort, Params)).

clear_keeps_the_quic_connections(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    [QuicConn] = connections(http3),
    ?assertMatch({http3, _, _}, probe(TcpPort, [{<<"value">>, <<"clear">>}])),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])),
    ?assertEqual([{QuicConn, idle}], connection_states(http3)).

expired_alternative_keeps_the_quic_connections(Config) ->
    TcpPort = ?config(tcp_port, Config),
    Short = [{<<"value">>, h3_value(?config(quic_port, Config), <<"; ma=2">>)}],
    ok = start_pool(TcpPort, #{}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, Short)),
    ok = wait_moved(http3, 1),
    [QuicConn] = connections(http3),
    receive
    after 2100 -> ok
    end,
    ?assertMatch({http3, _, _}, probe(TcpPort, [])),
    ?assertEqual([{QuicConn, idle}], connection_states(http3)),
    ok = kill_and_forget(QuicConn),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

quic_connect_failure_is_sticky(Config) ->
    TcpPort = ?config(tcp_port, Config),
    {ok, Silent} = gen_udp:open(0, [binary, {active, false}]),
    {ok, SilentPort} = inet:port(Silent),
    Dead = [{<<"value">>, h3_value(SilentPort, <<>>)}],
    ok = start_pool(TcpPort, #{}, Config),
    ok = nhttpc_log_capture:attach(connect_failed),
    ?assertMatch({http2, _, _}, probe(TcpPort, Dead)),
    [TcpConn] = connections(http2),
    ?assertMatch([#{transport := quic}], nhttpc_log_capture:reports(?WAIT_MS)),
    ok = nhttpc_log_capture:detach(),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertEqual([{TcpConn, idle}], connection_states(http2)),
    ?assertEqual([], connections(http3)),
    ok = gen_udp:close(Silent).

empty_pool_forgets_the_quic_failure(Config) ->
    TcpPort = ?config(tcp_port, Config),
    {ok, Silent} = gen_udp:open(0, [binary, {active, false}]),
    {ok, SilentPort} = inet:port(Silent),
    ok = start_pool(TcpPort, #{}, Config),
    ok = nhttpc_log_capture:attach(connect_failed),
    ?assertMatch({http2, _, _}, probe(TcpPort, [{<<"value">>, h3_value(SilentPort, <<>>)}])),
    ?assertMatch([#{transport := quic}], nhttpc_log_capture:reports(?WAIT_MS)),
    ok = nhttpc_log_capture:detach(),
    ok = gen_udp:close(Silent),
    [TcpConn] = connections(http2),
    ok = kill_and_forget(TcpConn),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])).

misdirected_request_on_quic_is_sticky(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    ?assertMatch(
        {ok, #{status := 421, body := <<"http3 ", _/binary>>}},
        get(TcpPort, [{<<"status">>, <<"421">>}])
    ),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

misdirected_request_moves_the_pool_back_to_tcp(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{size => 2, stream_selection => spread}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 2),
    ?assertMatch(
        {ok, #{status := 421, body := <<"http3 ", _/binary>>}},
        get(TcpPort, [{<<"status">>, <<"421">>}])
    ),
    ok = wait_moved(http2, 2),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

http1_connection_reads_alt_svc(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{versions => [http3, http1_1]}, Config),
    ?assertMatch({http1_1, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])).

busy_http1_connection_retires_at_checkin(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{versions => [http3, http1_1], size => 2}, Config),
    Mgr = nhttpc_pool:manager(discovery_pool),
    ok = nhttpc_pool:wait_ready(Mgr, ?WAIT_MS),
    {ok, Held} = nhttpc_pool:checkout(Mgr, ?WAIT_MS),
    ?assertMatch({http1_1, _, _}, probe(TcpPort, [])),
    ok = wait_until(fun() -> length(connections(http3)) =:= 2 end),
    ?assertEqual([Held], connections(http1_1)),
    MRef = erlang:monitor(process, Held),
    ok = nhttpc_pool:checkin(Mgr, Held),
    receive
        {'DOWN', MRef, process, Held, normal} -> ok
    after ?WAIT_MS -> ct:fail("the busy connection did not retire")
    end,
    ok = wait_moved(http3, 2),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])).

alt_svc_on_quic_is_authoritative(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = wait_moved(http3, 1),
    ?assertMatch({http3, _, _}, probe(TcpPort, [{<<"value">>, <<"clear">>}])),
    [QuicConn] = connections(http3),
    ok = kill_and_forget(QuicConn),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

tcp_connect_failure_keeps_discovery(Config) ->
    ok = stop_server(?config(server, Config)),
    Port = free_port(),
    ok = nhttpc_log_capture:attach(connect_failed),
    ok = start_pool(Port, #{}, Config),
    Failures = nhttpc_log_capture:reports(?WAIT_MS),
    ok = nhttpc_log_capture:detach(),
    ?assertMatch([#{event := connect_failed} | _], Failures),
    {Server, Port, Port} = start_server(Port, Config),
    ?assertMatch({http2, _, _}, probe(Port, [])),
    ok = wait_moved(http3, 1),
    ?assertMatch({http3, _, _}, probe(Port, [])),
    ok = stop_server(Server).

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

start_server(Port, Config) ->
    start_server(Port, #{}, Config).

start_server(Port, Extra, Config) ->
    {ok, Server} = nhttp:start_link(
        discovery_server,
        maps:merge(
            #{
                port => Port,
                handler => nhttp_test_handler,
                versions => [http1_1, http2, http3],
                tls => #{certfile => ?config(certfile, Config), keyfile => ?config(keyfile, Config)}
            },
            Extra
        )
    ),
    unlink(Server),
    {ok, TcpPort} = nhttp:get_port(Server, tcp),
    {ok, QuicPort} = nhttp:get_port(Server, quic),
    {Server, TcpPort, QuicPort}.

free_port() ->
    {ok, Listen} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    Port.

stop_server(Server) ->
    case is_process_alive(Server) of
        true -> nhttpc_test_server:stop(Server);
        false -> ok
    end.

start_pool(Port, Extra, Config) ->
    {ok, Sup} = nhttpc_pool_sup:start_link(
        discovery_pool,
        maps:merge(
            #{
                host => <<"127.0.0.1">>,
                port => Port,
                versions => [http3, http2],
                http3 => alt_svc,
                tls => #{cacertfile => ?config(cacertfile, Config)},
                size => 1,
                max_overflow => 0,
                reconnect_backoff_base => 50,
                reconnect_backoff_max => 200,
                timeouts => #{connect => 1000, checkout => 10000}
            },
            Extra
        )
    ),
    unlink(Sup),
    ok.

get(Port, Params) ->
    Query =
        case Params of
            [] -> <<>>;
            _ -> <<"?", (iolist_to_binary(uri_string:compose_query(Params)))/binary>>
        end,
    Url = <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, "/alt-svc", Query/binary>>,
    nhttpc:get(Url, #{via => {pool, discovery_pool}}).

probe(Port, Params) ->
    {ok, #{status := 200, body := Body}} = get(Port, Params),
    [Version, Authority, AltUsed] = binary:split(Body, <<" ">>, [global]),
    {binary_to_existing_atom(Version), Authority, AltUsed}.

h3_value(Port, Parameters) ->
    <<"h3=\":", (integer_to_binary(Port))/binary, "\"", Parameters/binary>>.

authority(Port) ->
    <<"127.0.0.1:", (integer_to_binary(Port))/binary>>.

slow_status({Pid, MRef}) ->
    receive
        {'DOWN', MRef, process, Pid, {ok, #{status := Status}}} -> Status;
        {'DOWN', MRef, process, Pid, Other} -> ct:fail("slow request: ~p", [Other])
    after ?WAIT_MS -> ct:fail("slow request did not end")
    end.

start_loader(Port) ->
    Test = self(),
    spawn_link(fun() -> load(Port, Test, []) end).

load(Port, Test, Acc) ->
    receive
        stop -> Test ! {loaded, self(), Acc}
    after 0 ->
        Result =
            case get(Port, []) of
                {ok, #{status := 200}} -> ok;
                Other -> Other
            end,
        load(Port, Test, [Result | Acc])
    end.

stop_loader(Loader) ->
    Loader ! stop,
    receive
        {loaded, Loader, Results} -> Results
    after ?WAIT_MS -> ct:fail("the loader did not stop")
    end.

move_events(Mgr) ->
    receive
        {trace, Mgr, send, '$nhttpc_retire', _Conn} ->
            [retire | move_events(Mgr)];
        {trace, Mgr, 'receive', {'$gen_cast', {connection_ready, _Conn, _Protocol, _Max}}} ->
            [ready | move_events(Mgr)];
        {trace, Mgr, _Kind, _Msg} ->
            move_events(Mgr);
        {trace, Mgr, _Kind, _Msg, _To} ->
            move_events(Mgr)
    after 0 -> []
    end.

back_to_back_retires([retire, retire | _] = Events) -> Events;
back_to_back_retires([_Event | Rest]) -> back_to_back_retires(Rest);
back_to_back_retires([]) -> [].

detach_capture(true) -> nhttpc_log_capture:detach();
detach_capture(false) -> ok.

kill_and_forget(Conn) ->
    MRef = erlang:monitor(process, Conn),
    exit(Conn, kill),
    receive
        {'DOWN', MRef, process, Conn, killed} -> ok
    after ?WAIT_MS -> ct:fail("~p did not exit", [Conn])
    end,
    wait_until(fun() -> not lists:member(Conn, all_connections()) end).

wait_moved(Protocol, Count) ->
    Other =
        case Protocol of
            http3 -> [http2, http1_1];
            http2 -> [http3]
        end,
    wait_until(fun() ->
        length(connections(Protocol)) =:= Count andalso
            lists:all(fun(P) -> connections(P) =:= [] end, Other)
    end).

wait_until(Pred) ->
    wait_until(Pred, erlang:monotonic_time(millisecond) + ?WAIT_MS).

wait_until(Pred, Deadline) ->
    case {Pred(), erlang:monotonic_time(millisecond) < Deadline} of
        {true, _} ->
            _ = sys:get_state(nhttpc_pool:manager(discovery_pool)),
            ok;
        {false, true} ->
            receive
            after ?POLL_MS -> wait_until(Pred, Deadline)
            end;
        {false, false} ->
            ct:fail("the pool never reached the state, connections ~p", [table()])
    end.

table() ->
    ets:tab2list(element(4, persistent_term:get({nhttpc_pool, discovery_pool}))).

all_connections() ->
    [Pid || {Pid, _P, _State, _Slots} <- table()].

connections(Protocol) ->
    [Pid || {Pid, _State} <- connection_states(Protocol)].

connection_states(Protocol) ->
    Tag =
        case Protocol of
            http3 -> h3;
            http2 -> h2;
            http1_1 -> h1
        end,
    [{Pid, State} || {Pid, P, State, _Slots} <- table(), P =:= Tag].
