-module(nhttpc_h3_discovery_SUITE).

-moduledoc """
HTTP/3 endpoint discovery in a pool whose `versions` puts `http3` first,
with a TCP version after it.

The server is one nhttp listener for HTTP/1.1, HTTP/2 and HTTP/3. With
`port => 0` its TCP and UDP ports differ, and it advertises
`h3=":<udp port>"` on every TCP response. The `/alt-svc` route of
`nhttp_test_handler` overrides the field and reports the version, the
authority and the `alt-used` field of each request.

A pool with `max_streams_per_connection => N` drains its connection when
the Nth stream opens and opens the replacement at once. The cases use
that to make the pool open its next connection at a known point.

Every case but one starts the server on one port number for TCP and UDP,
so a pool that connected with QUIC before any `Alt-Svc` would succeed and
the case would see it. `advertised_alternative_opens_quic` takes two
ports, so the alternative is on another port than the origin.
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
    advertised_alternative_opens_quic/1,
    alternative_on_another_host_is_ignored/1,
    stale_alternative_is_ignored/1,
    clear_empties_the_cache/1,
    quic_connect_failure_is_sticky/1,
    misdirected_request_on_quic_is_sticky/1,
    http1_connection_reads_alt_svc/1,
    alt_svc_on_quic_is_authoritative/1,
    tcp_connect_failure_keeps_discovery/1
]).

all() ->
    [
        first_connection_uses_tcp,
        advertised_alternative_opens_quic,
        alternative_on_another_host_is_ignored,
        stale_alternative_is_ignored,
        clear_empties_the_cache,
        quic_connect_failure_is_sticky,
        misdirected_request_on_quic_is_sticky,
        http1_connection_reads_alt_svc,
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

init_per_testcase(advertised_alternative_opens_quic, Config) ->
    {Server, TcpPort, QuicPort} = start_server(0, Config),
    [{server, Server}, {tcp_port, TcpPort}, {quic_port, QuicPort} | Config];
init_per_testcase(_Case, Config) ->
    {Server, TcpPort, QuicPort} = start_server(free_port(), Config),
    [{server, Server}, {tcp_port, TcpPort}, {quic_port, QuicPort} | Config].

end_per_testcase(_Case, Config) ->
    _ = nhttpc_pool_sup:stop(discovery_pool),
    ok = stop_server(?config(server, Config)).

%%%-----------------------------------------------------------------------------
%%% CASES
%%%-----------------------------------------------------------------------------

first_connection_uses_tcp(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{}, Config),
    ?assertEqual({http2, authority(TcpPort), <<"none">>}, probe(TcpPort, [])).

advertised_alternative_opens_quic(Config) ->
    TcpPort = ?config(tcp_port, Config),
    QuicPort = ?config(quic_port, Config),
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertEqual(
        {http3, authority(TcpPort), authority(QuicPort)},
        probe(TcpPort, [])
    ).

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

clear_empties_the_cache(Config) ->
    TcpPort = ?config(tcp_port, Config),
    Clear = [{<<"value">>, <<"clear">>}],
    ok = start_pool(TcpPort, #{max_streams_per_connection => 3}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, Clear)),
    ?assertMatch({http2, _, _}, probe(TcpPort, Clear)),
    ?assertMatch({http2, _, _}, probe(TcpPort, Clear)).

quic_connect_failure_is_sticky(Config) ->
    TcpPort = ?config(tcp_port, Config),
    {ok, Silent} = gen_udp:open(0, [binary, {active, false}]),
    {ok, SilentPort} = inet:port(Silent),
    Dead = [{<<"value">>, h3_value(SilentPort, <<>>)}],
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, Dead)),
    ?assertMatch({http2, _, _}, probe(TcpPort, Dead)),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ok = gen_udp:close(Silent).

misdirected_request_on_quic_is_sticky(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch(
        {ok, #{status := 421, body := <<"http3 ", _/binary>>}},
        get(TcpPort, [{<<"status">>, <<"421">>}])
    ),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

http1_connection_reads_alt_svc(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{versions => [http3, http1_1]}, Config),
    ok = nhttpc_pool:wait_ready(nhttpc_pool:manager(discovery_pool), 5000),
    [TcpConn] = connections(http1_1),
    MRef = erlang:monitor(process, TcpConn),
    Url = <<"https://127.0.0.1:", (integer_to_binary(TcpPort))/binary, "/close-connection">>,
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, #{via => {pool, discovery_pool}})),
    receive
        {'DOWN', MRef, process, TcpConn, _Reason} -> ok
    after 5000 -> ct:fail("the TCP connection did not close")
    end,
    ok = wait_forgotten(TcpConn, erlang:monotonic_time(millisecond) + 5000),
    ?assertMatch({http3, _, _}, probe(TcpPort, [])).

alt_svc_on_quic_is_authoritative(Config) ->
    TcpPort = ?config(tcp_port, Config),
    ok = start_pool(TcpPort, #{max_streams_per_connection => 2}, Config),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])),
    ?assertMatch({http3, _, _}, probe(TcpPort, [{<<"value">>, <<"clear">>}])),
    [QuicConn] = connections(http3),
    MRef = erlang:monitor(process, QuicConn),
    exit(QuicConn, kill),
    receive
        {'DOWN', MRef, process, QuicConn, killed} -> ok
    after 5000 -> ct:fail("the QUIC connection did not exit")
    end,
    ok = wait_forgotten(QuicConn, erlang:monotonic_time(millisecond) + 5000),
    ?assertMatch({http2, _, _}, probe(TcpPort, [])).

tcp_connect_failure_keeps_discovery(Config) ->
    ok = stop_server(?config(server, Config)),
    Port = free_port(),
    ok = nhttpc_log_capture:attach(connect_failed),
    ok = start_pool(Port, #{max_streams_per_connection => 2}, Config),
    Failures = nhttpc_log_capture:reports(5000),
    ok = nhttpc_log_capture:detach(),
    ?assertMatch([#{event := connect_failed} | _], Failures),
    {Server, Port, Port} = start_server(Port, Config),
    ?assertMatch({http2, _, _}, probe(Port, [])),
    ?assertMatch({http2, _, _}, probe(Port, [])),
    ?assertMatch({http3, _, _}, probe(Port, [])),
    ok = stop_server(Server).

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

start_server(Port, Config) ->
    {ok, Server} = nhttp:start_link(discovery_server, #{
        port => Port,
        handler => nhttp_test_handler,
        versions => [http1_1, http2, http3],
        tls => #{certfile => ?config(certfile, Config), keyfile => ?config(keyfile, Config)}
    }),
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

wait_forgotten(Conn, Deadline) ->
    ConnEts = element(4, persistent_term:get({nhttpc_pool, discovery_pool})),
    case {ets:member(ConnEts, Conn), erlang:monotonic_time(millisecond) < Deadline} of
        {false, _} ->
            _ = sys:get_state(nhttpc_pool:manager(discovery_pool)),
            ok;
        {true, true} ->
            receive
            after 10 -> wait_forgotten(Conn, Deadline)
            end;
        {true, false} ->
            ct:fail("the pool did not forget ~p", [Conn])
    end.

connections(Protocol) ->
    ConnEts = element(4, persistent_term:get({nhttpc_pool, discovery_pool})),
    Tag =
        case Protocol of
            http3 -> h3;
            http2 -> h2;
            http1_1 -> h1
        end,
    [Pid || {Pid, P, _State, _Slots} <- ets:tab2list(ConnEts), P =:= Tag].
