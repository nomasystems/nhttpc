-module(nhttpc_tls_versions_SUITE).
-moduledoc """
`tls => #{versions => V}` limits the TLS handshake to `V` on every TCP
path: oneshot requests and streams, their HTTP/3 fallback, `open/2` and
its fallback, pools and WebSocket. The servers accept TLS 1.2 only, so
an offer of TLS 1.3 alone fails with a `protocol_version` alert.
""".

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([all/0, init_per_suite/1, end_per_suite/1]).
-export([
    oneshot_offers_only_tls_versions/1,
    oneshot_stream_offers_only_tls_versions/1,
    oneshot_fallback_offers_only_tls_versions/1,
    open_offers_only_tls_versions/1,
    open_fallback_offers_only_tls_versions/1,
    pool_offers_only_tls_versions/1,
    ws_offers_only_tls_versions/1,
    ws_refuses_unsupported_tls_versions/1
]).

-define(TLS12_ONLY, [{versions, ['tlsv1.2']}]).

all() ->
    [
        oneshot_offers_only_tls_versions,
        oneshot_stream_offers_only_tls_versions,
        oneshot_fallback_offers_only_tls_versions,
        open_offers_only_tls_versions,
        open_fallback_offers_only_tls_versions,
        pool_offers_only_tls_versions,
        ws_offers_only_tls_versions,
        ws_refuses_unsupported_tls_versions
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(ssl),
    Conf = filename:join([code:lib_dir(nhttpc), "test", "conf"]),
    Tls = #{
        certfile => filename:join(Conf, "server.pem"),
        keyfile => filename:join(Conf, "server.key"),
        extra => ?TLS12_ONLY
    },
    {ok, HttpPid} = nhttp:start_link(tls12_http_server, #{
        port => 0,
        handler => nhttp_test_handler,
        versions => [http2, http1_1],
        tls => Tls
    }),
    unlink(HttpPid),
    {ok, HttpPort} = nhttp:get_port(HttpPid),
    {ok, WsPid} = nhttp:start_link(tls12_ws_server, #{
        port => 0,
        handler => nhttpc_ws_test_handler,
        versions => [http1_1],
        telemetry => false,
        tls => Tls
    }),
    unlink(WsPid),
    {ok, WsPort} = nhttp:get_port(WsPid),
    ok = assert_tls12_only(HttpPort),
    ok = assert_tls12_only(WsPort),
    [
        {http_pid, HttpPid},
        {http_port, HttpPort},
        {ws_pid, WsPid},
        {ws_port, WsPort},
        {ca_file, filename:join(Conf, "ca.pem")}
        | Config
    ].

end_per_suite(Config) ->
    nhttpc_test_server:stop(?config(ws_pid, Config)),
    nhttpc_test_server:stop(?config(http_pid, Config)).

oneshot_offers_only_tls_versions(Config) ->
    Url = url(Config),
    ?assertMatch(
        {error, {tls_error, {tls_alert, {protocol_version, _}}}},
        nhttpc:get(Url, opts(['tlsv1.3'], Config))
    ),
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, opts(['tlsv1.2'], Config))),
    ?assertMatch({ok, #{status := 200}}, nhttpc:get(Url, default_opts(Config))).

oneshot_stream_offers_only_tls_versions(Config) ->
    {ok, Req} = nhttpc:url(get, url(Config)),
    {ok, Handle} = nhttpc:stream(Req, opts(['tlsv1.3'], Config)),
    receive
        {nhttpc, Handle, {error, Reason}} ->
            ?assertMatch({tls_error, {tls_alert, {protocol_version, _}}}, Reason);
        {nhttpc, Handle, Event} ->
            ct:fail("stream event before the error: ~p", [Event])
    after 5000 -> ct:fail("the stream did not fail")
    end.

oneshot_fallback_offers_only_tls_versions(Config) ->
    Opts = (opts(['tlsv1.3'], Config))#{versions => [http3, http2]},
    ?assertMatch(
        {error, {tls_error, {tls_alert, {protocol_version, _}}}}, nhttpc:get(url(Config), Opts)
    ).

open_offers_only_tls_versions(Config) ->
    ?assertMatch(
        {error,
            {connect_error,
                {connection_died, {shutdown, {tls_error, {tls_alert, {protocol_version, _}}}}}}},
        nhttpc:open(target(Config), opts(['tlsv1.3'], Config))
    ),
    {ok, Conn} = nhttpc:open(target(Config), opts(['tlsv1.2'], Config)),
    ok = nhttpc:close(Conn).

open_fallback_offers_only_tls_versions(Config) ->
    Opts = (opts(['tlsv1.3'], Config))#{versions => [http3, http2]},
    ?assertMatch(
        {error,
            {connect_error,
                {connection_died, {shutdown, {tls_error, {tls_alert, {protocol_version, _}}}}}}},
        nhttpc:open(target(Config), Opts)
    ).

pool_offers_only_tls_versions(Config) ->
    ?assertEqual({error, {timeout, checkout}}, pool_get(tls13_pool, ['tlsv1.3'], Config)),
    ?assertMatch({ok, #{status := 200}}, pool_get(tls12_pool, ['tlsv1.2'], Config)).

ws_offers_only_tls_versions(Config) ->
    ?assertMatch(
        {error, {connect_error, {tls_error, {tls_alert, {protocol_version, _}}}}},
        nhttpc:ws_open(ws_url(Config), ws_opts(['tlsv1.3']))
    ),
    {ok, Handle} = nhttpc:ws_open(ws_url(Config), ws_opts(['tlsv1.2'])),
    ok = nhttpc:cancel(Handle).

ws_refuses_unsupported_tls_versions(Config) ->
    ?assertEqual(
        {error, {invalid_opts, {bad_tls_versions, ['tlsv1.1']}}},
        nhttpc:ws_open(ws_url(Config), ws_opts(['tlsv1.1']))
    ).

assert_tls12_only(Port) ->
    {error, {tls_alert, {protocol_version, _}}} = raw_connect(Port, ['tlsv1.3']),
    {ok, Socket} = raw_connect(Port, ['tlsv1.2']),
    ssl:close(Socket).

raw_connect(Port, Versions) ->
    ssl:connect("127.0.0.1", Port, [{verify, verify_none}, {versions, Versions}], 2000).

pool_get(PoolRef, Versions, Config) ->
    {ok, PoolSup} = nhttpc_pool_sup:start_link(PoolRef, #{
        host => <<"127.0.0.1">>,
        port => ?config(http_port, Config),
        versions => [http2, http1_1],
        tls => #{cacertfile => ?config(ca_file, Config), versions => Versions},
        size => 1,
        max_overflow => 0,
        timeouts => #{connect => 1000, checkout => 1000}
    }),
    unlink(PoolSup),
    Result = nhttpc:get(url(Config), #{via => {pool, PoolRef}}),
    ok = nhttpc_pool_sup:stop(PoolRef),
    Result.

opts(Versions, Config) ->
    #{
        tls => #{cacertfile => ?config(ca_file, Config), versions => Versions},
        timeouts => #{connect => 1000, request => 5000}
    }.

default_opts(Config) ->
    #{tls => #{cacertfile => ?config(ca_file, Config)}, timeouts => #{connect => 1000}}.

ws_opts(Versions) ->
    #{tls => #{verify => verify_none, versions => Versions}, timeouts => #{connect => 1000}}.

target(Config) ->
    #{host => <<"127.0.0.1">>, port => ?config(http_port, Config)}.

url(Config) ->
    <<"https://127.0.0.1:", (integer_to_binary(?config(http_port, Config)))/binary, "/echo">>.

ws_url(Config) ->
    <<"wss://127.0.0.1:", (integer_to_binary(?config(ws_port, Config)))/binary, "/ws/echo">>.
