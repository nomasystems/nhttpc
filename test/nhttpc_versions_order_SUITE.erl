-module(nhttpc_versions_order_SUITE).

-moduledoc """
The order of `versions` is the order of the connect attempts. A failed
connect moves to the other transport (RFC 9114 Section 3.1). A failure
after the connect does not, because the request can have reached the
server.

Each case binds its servers to one free port number, so a TCP listener
and a UDP listener answer on the same port, as an origin does. The
`/alt-svc` route of `nhttp_test_handler` reports the version of each
request.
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
    oneshot_tcp_first_uses_tcp/1,
    oneshot_tcp_first_falls_back_to_quic/1,
    oneshot_quic_first_falls_back_to_tcp/1,
    oneshot_failure_after_the_tcp_connect_is_not_replayed/1,
    oneshot_failed_fallback_returns_the_last_error/1,
    stream_tcp_first_uses_tcp/1,
    stream_tcp_first_falls_back_to_quic/1,
    open_tcp_first_uses_tcp/1,
    open_tcp_first_falls_back_to_quic/1,
    open_quic_first_falls_back_to_tcp/1,
    open_failed_fallback_returns_the_last_error/1,
    pool_tcp_first_uses_tcp/1,
    pool_tcp_first_falls_back_to_quic/1,
    pool_quic_first_uses_quic/1,
    pool_quic_first_falls_back_to_tcp_at_once/1,
    pool_keeps_the_first_handshake/1,
    pool_selects_again_when_empty/1,
    pool_failed_round_counts_one_failure/1
]).

-define(WAIT_MS, 10000).
-define(QUIET_MS, 300).

all() ->
    [
        oneshot_tcp_first_uses_tcp,
        oneshot_tcp_first_falls_back_to_quic,
        oneshot_quic_first_falls_back_to_tcp,
        oneshot_failure_after_the_tcp_connect_is_not_replayed,
        oneshot_failed_fallback_returns_the_last_error,
        stream_tcp_first_uses_tcp,
        stream_tcp_first_falls_back_to_quic,
        open_tcp_first_uses_tcp,
        open_tcp_first_falls_back_to_quic,
        open_quic_first_falls_back_to_tcp,
        open_failed_fallback_returns_the_last_error,
        pool_tcp_first_uses_tcp,
        pool_tcp_first_falls_back_to_quic,
        pool_quic_first_uses_quic,
        pool_quic_first_falls_back_to_tcp_at_once,
        pool_keeps_the_first_handshake,
        pool_selects_again_when_empty,
        pool_failed_round_counts_one_failure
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

init_per_testcase(Case, Config) ->
    [{port, free_port()}, {server_name, Case} | Config].

end_per_testcase(Case, _Config) ->
    ok = nhttpc_pool_sup:stop(order_pool),
    ok = stop_registered(quic_server),
    stop_registered(Case).

stop_registered(Name) ->
    case whereis(Name) of
        undefined -> ok;
        Server -> stop_server(Server)
    end.

%%%-----------------------------------------------------------------------------
%%% ONESHOT
%%%-----------------------------------------------------------------------------

oneshot_tcp_first_uses_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2, http3], Config),
    ?assertEqual({ok, http2}, get_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

oneshot_tcp_first_falls_back_to_quic(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http3], Config),
    ?assertEqual({ok, http3}, get_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

oneshot_quic_first_falls_back_to_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2], Config),
    ?assertEqual({ok, http2}, get_version(Port, [http3, http2], Config)),
    ok = stop_server(Server).

oneshot_failure_after_the_tcp_connect_is_not_replayed(Config) ->
    Port = ?config(port, Config),
    {Listener, Acceptor} = start_closing_tls_server(Port, Config),
    {ok, Udp} = gen_udp:open(Port, [binary, {active, true}]),
    {ok, Post} = nhttpc:url(post, url(Port, <<"/echo">>)),
    Request = Post#{body => <<"once">>},
    ?assertMatch({error, _}, nhttpc:request(Request, client_opts([http2, http3], Config))),
    ?assertEqual(no_quic, quic_attempt(Udp)),
    ok = gen_udp:close(Udp),
    ok = stop_closing_tls_server(Listener, Acceptor).

oneshot_failed_fallback_returns_the_last_error(Config) ->
    Port = ?config(port, Config),
    {ok, Udp} = gen_udp:open(Port, [binary, {active, false}]),
    TcpFirst = get_version(Port, [http2, http3], Config),
    ?assertMatch({error, {connect_error, _}}, TcpFirst),
    ?assertNotEqual(econnrefused, connect_reason(TcpFirst)),
    QuicFirst = get_version(Port, [http3, http2], Config),
    ?assertMatch({error, {connect_error, _}}, QuicFirst),
    ?assertEqual(econnrefused, connect_reason(QuicFirst)),
    ok = gen_udp:close(Udp).

%%%-----------------------------------------------------------------------------
%%% ONESHOT STREAM
%%%-----------------------------------------------------------------------------

stream_tcp_first_uses_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2, http3], Config),
    ?assertEqual({ok, http2}, stream_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

stream_tcp_first_falls_back_to_quic(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http3], Config),
    ?assertEqual({ok, http3}, stream_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

%%%-----------------------------------------------------------------------------
%%% OPEN
%%%-----------------------------------------------------------------------------

open_tcp_first_uses_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2, http3], Config),
    ?assertEqual({ok, http2}, open_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

open_tcp_first_falls_back_to_quic(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http3], Config),
    ?assertEqual({ok, http3}, open_version(Port, [http2, http3], Config)),
    ok = stop_server(Server).

open_quic_first_falls_back_to_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2], Config),
    ?assertEqual({ok, http2}, open_version(Port, [http3, http2], Config)),
    ok = stop_server(Server).

open_failed_fallback_returns_the_last_error(Config) ->
    Port = ?config(port, Config),
    {ok, Udp} = gen_udp:open(Port, [binary, {active, false}]),
    TcpFirst = open_version(Port, [http2, http3], Config),
    QuicFirst = open_version(Port, [http3, http2], Config),
    ?assertMatch({error, {connect_error, _}}, TcpFirst),
    ?assertNotEqual(econnrefused, connect_reason(TcpFirst)),
    ?assertMatch({error, {connect_error, _}}, QuicFirst),
    ?assertEqual(econnrefused, connect_reason(QuicFirst)),
    ok = gen_udp:close(Udp).

%%%-----------------------------------------------------------------------------
%%% POOL
%%%-----------------------------------------------------------------------------

pool_tcp_first_uses_tcp(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2, http3], Config),
    ok = start_pool(Port, #{versions => [http2, http3], max_streams_per_connection => 2}, Config),
    ?assertEqual([http2, http2, http2], [pool_version(Port) || _ <- lists:seq(1, 3)]),
    ok = stop_pool(),
    ok = stop_server(Server).

pool_tcp_first_falls_back_to_quic(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http3], Config),
    ok = start_pool(Port, #{versions => [http2, http3]}, Config),
    ?assertEqual(http3, pool_version(Port)),
    ok = stop_pool(),
    ok = stop_server(Server).

pool_quic_first_uses_quic(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2, http3], Config),
    ok = start_pool(Port, #{versions => [http3, http2]}, Config),
    ?assertEqual(http3, pool_version(Port)),
    ok = stop_pool(),
    ok = stop_server(Server).

pool_quic_first_falls_back_to_tcp_at_once(Config) ->
    Port = ?config(port, Config),
    Server = start_server(Port, [http1_1, http2], Config),
    Slow = #{versions => [http3, http2], reconnect_backoff_base => 60000},
    ok = start_pool(Port, Slow, Config),
    ?assertEqual(http2, pool_version(Port)),
    ok = stop_pool(),
    ok = stop_server(Server).

pool_keeps_the_first_handshake(Config) ->
    Port = ?config(port, Config),
    Tcp = start_server(Port, [http1_1, http2], Config),
    ok = start_pool(Port, #{versions => [http3, http2], max_streams_per_connection => 2}, Config),
    ?assertEqual(http2, pool_version(Port)),
    Quic = start_server(Port, [http3], [{server_name, quic_server} | Config]),
    ?assertEqual([http2, http2, http2], [pool_version(Port) || _ <- lists:seq(1, 3)]),
    ok = stop_pool(),
    ok = stop_server(Quic),
    ok = stop_server(Tcp).

pool_selects_again_when_empty(Config) ->
    Port = ?config(port, Config),
    Tcp = start_server(Port, [http1_1, http2], Config),
    ok = start_pool(Port, #{versions => [http3, http2]}, Config),
    ?assertEqual(http2, pool_version(Port)),
    Quic = start_server(Port, [http3], [{server_name, quic_server} | Config]),
    [Conn] = pool_connections(),
    MonRef = monitor(process, Conn),
    exit(Conn, kill),
    receive
        {'DOWN', MonRef, process, Conn, killed} -> ok
    after ?WAIT_MS -> ct:fail(connection_did_not_exit)
    end,
    ok = wait_forgotten(Conn, erlang:monotonic_time(millisecond) + ?WAIT_MS),
    ?assertEqual(http3, pool_version(Port)),
    ok = stop_pool(),
    ok = stop_server(Quic),
    ok = stop_server(Tcp).

pool_failed_round_counts_one_failure(Config) ->
    Port = ?config(port, Config),
    {ok, Udp} = gen_udp:open(Port, [binary, {active, false}]),
    Slow = #{versions => [http3, http2], reconnect_backoff_base => 60000},
    ok = nhttpc_log_capture:attach(connect_failed),
    ok = start_pool(Port, Slow, Config),
    Failures = connect_failures(2),
    ok = nhttpc_log_capture:detach(),
    ?assertMatch([_, _], Failures),
    ?assertEqual(1, consecutive_failures()),
    ok = stop_pool(),
    ok = gen_udp:close(Udp).

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

start_pool(Port, Extra, Config) ->
    {ok, Sup} = nhttpc_pool_sup:start_link(
        order_pool,
        maps:merge(
            #{
                host => <<"127.0.0.1">>,
                port => Port,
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

stop_pool() ->
    nhttpc_pool_sup:stop(order_pool).

pool_version(Port) ->
    {ok, #{status := 200, body := Body}} =
        nhttpc:get(url(Port, <<"/alt-svc">>), #{via => {pool, order_pool}}),
    body_version(Body).

pool_connections() ->
    ConnEts = element(4, persistent_term:get({nhttpc_pool, order_pool})),
    [Pid || {Pid, _Protocol, _State, _Slots} <- ets:tab2list(ConnEts)].

consecutive_failures() ->
    Mgr = nhttpc_pool:manager(order_pool),
    element(record_position(nhttpc_pool, state, consecutive_failures), sys:get_state(Mgr)).

record_position(Module, Record, Field) ->
    {Module, Beam, _File} = code:get_object_code(Module),
    {ok, {Module, [{abstract_code, {_Version, Forms}}]}} = beam_lib:chunks(Beam, [abstract_code]),
    [Fields] = [Fs || {attribute, _Anno, record, {Name, Fs}} <- Forms, Name =:= Record],
    Names = [field_name(F) || F <- Fields],
    length(lists:takewhile(fun(Name) -> Name =/= Field end, Names)) + 2.

field_name({record_field, _, {atom, _, Name}}) -> Name;
field_name({record_field, _, {atom, _, Name}, _Default}) -> Name;
field_name({typed_record_field, Field, _Type}) -> field_name(Field).

wait_forgotten(Conn, Deadline) ->
    case {lists:member(Conn, pool_connections()), erlang:monotonic_time(millisecond) < Deadline} of
        {false, _} -> ok;
        {true, true} -> wait_forgotten(Conn, Deadline);
        {true, false} -> ct:fail({still_in_pool, Conn})
    end.

connect_failures(0) ->
    [];
connect_failures(Count) ->
    case nhttpc_log_capture:reports(?WAIT_MS) of
        [] -> ct:fail(no_connect_failure);
        Reports -> Reports ++ connect_failures(max(0, Count - length(Reports)))
    end.

start_server(Port, Versions, Config) ->
    {ok, Server} = nhttp:start_link(?config(server_name, Config), #{
        port => Port,
        handler => nhttp_test_handler,
        versions => Versions,
        tls => #{certfile => ?config(certfile, Config), keyfile => ?config(keyfile, Config)}
    }),
    unlink(Server),
    Server.

stop_server(Server) ->
    MonRef = monitor(process, Server),
    ok = nhttp:stop(Server),
    receive
        {'DOWN', MonRef, process, Server, _Reason} -> ok
    after ?WAIT_MS -> ct:fail(server_did_not_stop)
    end.

free_port() ->
    {ok, Listen} = gen_tcp:listen(0, []),
    {ok, Port} = inet:port(Listen),
    ok = gen_tcp:close(Listen),
    {ok, Udp} = gen_udp:open(Port, []),
    ok = gen_udp:close(Udp),
    Port.

client_opts(Versions, Config) ->
    #{
        versions => Versions,
        tls => #{cacertfile => ?config(cacertfile, Config)},
        timeouts => #{connect => 1000, request => 5000}
    }.

url(Port, Path) ->
    <<"https://127.0.0.1:", (integer_to_binary(Port))/binary, Path/binary>>.

open_version(Port, Versions, Config) ->
    Target = #{host => <<"127.0.0.1">>, port => Port},
    case nhttpc:open(Target, client_opts(Versions, Config)) of
        {ok, #{version := Version} = Conn} ->
            ok = nhttpc:close(Conn),
            {ok, Version};
        {error, _} = Error ->
            Error
    end.

get_version(Port, Versions, Config) ->
    case nhttpc:get(url(Port, <<"/alt-svc">>), client_opts(Versions, Config)) of
        {ok, #{status := 200, body := Body}} -> {ok, body_version(Body)};
        {error, _} = Error -> Error
    end.

stream_version(Port, Versions, Config) ->
    {ok, Req} = nhttpc:url(get, url(Port, <<"/alt-svc">>)),
    {ok, Handle} = nhttpc:stream(Req, client_opts(Versions, Config)),
    stream_body(Handle, <<>>).

stream_body(Handle, Acc) ->
    receive
        {nhttpc, Handle, {headers, 200, _Headers}} -> stream_body(Handle, Acc);
        {nhttpc, Handle, {data, Chunk, _More}} -> stream_body(Handle, <<Acc/binary, Chunk/binary>>);
        {nhttpc, Handle, {done, normal}} -> {ok, body_version(Acc)};
        {nhttpc, Handle, {error, Reason}} -> {error, Reason}
    after ?WAIT_MS -> ct:fail(no_stream_event)
    end.

body_version(Body) ->
    [Version | _] = binary:split(Body, <<" ">>),
    binary_to_existing_atom(Version).

connect_reason({error, {connect_error, Reason}}) -> innermost(Reason).

innermost({_Kind, Reason}) -> innermost(Reason);
innermost(Reason) -> Reason.

quic_attempt(Udp) ->
    receive
        {udp, Udp, _Ip, _Port, _Packet} -> quic_attempted
    after ?QUIET_MS -> no_quic
    end.

start_closing_tls_server(Port, Config) ->
    {ok, Listener} = ssl:listen(Port, [
        binary,
        {active, false},
        {reuseaddr, true},
        {certfile, ?config(certfile, Config)},
        {keyfile, ?config(keyfile, Config)}
    ]),
    Acceptor = spawn_link(fun() -> close_after_request(Listener) end),
    {Listener, Acceptor}.

close_after_request(Listener) ->
    {ok, Socket} = ssl:transport_accept(Listener),
    {ok, Tls} = ssl:handshake(Socket),
    {ok, _Request} = ssl:recv(Tls, 0),
    ok = ssl:close(Tls),
    receive
        stop -> ok
    end.

stop_closing_tls_server(Listener, Acceptor) ->
    unlink(Acceptor),
    Acceptor ! stop,
    ssl:close(Listener).
