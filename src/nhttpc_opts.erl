-module(nhttpc_opts).

-moduledoc """
Centralised validation and accessors for `nhttpc:opts/0` and
`nhttpc:pool_opts/0`.

Public entry points (`nhttpc:request/2`, every convenience verb,
`nhttpc:start_link/2`, …) call `normalize/1` or `normalize_pool/1`
exactly once. After normalisation, every internal consumer reads the
1.0 canonical vocabulary:

  * `timeouts => #{connect, request, checkout, idle}` (one mechanism).
  * `tls => #{...}` map mirroring `nhttp:tls/0` client-relevant keys.
  * `versions => [nhttp_lib:version()]`.
  * `body_to => {file, _} | {fold, F}`.
  * `body_from => {file, _} | {iter, F}`.

Unknown keys fail with `{invalid_opts, {unknown, Key}}`. The wire
transport is derived from URL scheme + `tls` presence + `versions`
(see `request_transport/2` / `pool_transport/1`).

## Sizing `size` and `max_overflow`

The pool grows to `size + max_overflow` connections. Under `pack` it
opens the next connection when no connection can take the request, for
lack of a stream slot or for lack of HTTP/2 send credit. The defaults,
`size => 4` and `max_overflow => 4`, fit an origin that credits on
receipt.

An origin that credits the connection window on processing bounds each
connection to `half_window / credit_latency` octets a second, where
`half_window` is the credit the peer returns at a time and
`credit_latency` is its response latency. The connections must cover
`offered_rate * body_size * credit_latency / half_window`, multiplied by
two for headroom. APNs returns 32830 octets at a time, 270 milliseconds
after the body at the median: 10000 requests a second of 134-octet
bodies need 11 connections at zero headroom, so `size => 22,
max_overflow => 11`. The `[nhttpc, connection, credit]` event reports
the peer's credit rate and inter-arrival, which are the inputs to the
rule.
""".

%%%-----------------------------------------------------------------------------
%% EXPORTS - NORMALISATION
%%%-----------------------------------------------------------------------------
-export([
    normalize/1,
    normalize_pool/1
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - ACCESSORS
%%%-----------------------------------------------------------------------------
-export([
    alpn/1,
    http3_mode/1,
    max_streams_per_connection/1,
    pool_transport/1,
    request_transport/2,
    send_queue_bounds/1,
    stream_selection/1,
    timeout/2,
    transports/1,
    timeout/3,
    tls/1,
    tls_connect_opts/1,
    validate_tls_versions/1,
    versions/1,
    versions/2
]).

-export_type([transport/0]).

-type transport() :: tcp | quic.

-type check(Detail) :: ok | {error, {invalid_opts, Detail}}.

-type alt_svc_refusal() ::
    alt_svc_outside_pools
    | alt_svc_without_tcp_version
    | alt_svc_with_tcp_version_first
    | alt_svc_with_proxy
    | alt_svc_with_verify_none.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(DEFAULT_REQUEST_TIMEOUT, 30_000).
-define(DEFAULT_CONNECT_TIMEOUT, 5_000).
-define(DEFAULT_CHECKOUT_TIMEOUT, 5_000).
-define(DEFAULT_IDLE_TIMEOUT, 60_000).
-define(DEFAULT_MAX_STREAMS_PER_CONNECTION, 1 bsl 29).
-define(MAX_STREAMS_PER_CONNECTION_BOUND, (1 bsl 30) - 1).
-define(TLS_CONNECT_KEYS, [
    certfile,
    keyfile,
    certs_keys,
    cacertfile,
    cacerts,
    alpn_advertised_protocols,
    verify,
    server_name_indication,
    tls_versions,
    supported_groups,
    wildcard_hostname,
    nodelay,
    send_timeout,
    buffer
]).
-define(TLS_VERSIONS, ['tlsv1.2', 'tlsv1.3']).

%%%-----------------------------------------------------------------------------
%% NORMALISATION
%%%-----------------------------------------------------------------------------
-doc """
Validate request options. Returns `{error, {invalid_opts, _}}` on
unknown keys or invalid cookie-jar values.
""".
-spec normalize(map()) -> {ok, nhttpc:opts()} | {error, {invalid_opts, term()}}.
normalize(Opts) when is_map(Opts) ->
    maybe
        ok ?= validate_keys(Opts, request_keys()),
        ok ?= validate_cookie_jar(Opts),
        ok ?= validate_versions_order(Opts),
        ok ?= validate_http3(request, Opts),
        ok ?= validate_http3_tls(Opts),
        ok ?= validate_tls_versions(Opts),
        {ok, Opts}
    end;
normalize(_Other) ->
    {error, {invalid_opts, not_a_map}}.

-doc """
Validate pool options. Same validation as `normalize/1`, with the
pool-specific whitelist (`host`, `port`, `size`, …).
""".
-spec normalize_pool(map()) ->
    {ok, nhttpc:pool_opts()} | {error, {invalid_opts, term()}}.
normalize_pool(Opts) when is_map(Opts) ->
    maybe
        ok ?= validate_keys(Opts, pool_keys()),
        ok ?= validate_stream_selection(Opts),
        ok ?= validate_max_streams_per_connection(Opts),
        ok ?= validate_send_queue_bounds(Opts),
        ok ?= validate_versions_order(Opts),
        ok ?= validate_http3(pool, Opts),
        ok ?= validate_http3_tls(Opts),
        ok ?= validate_tls_versions(Opts),
        {ok, Opts}
    end;
normalize_pool(_Other) ->
    {error, {invalid_opts, not_a_map}}.

%%%-----------------------------------------------------------------------------
%% ACCESSORS
%%%-----------------------------------------------------------------------------
-doc """
The number of streams an HTTP/2 connection opens before it retires.
A client opens odd stream identifiers from 1 and RFC 9113 section 5.1.1
caps them at 2^31 - 1, so one connection holds 2^30 streams. When the
connection reaches this count it tells its pool, serves what is in
flight, and exits. The pool opens the replacement the moment the drain
starts. The default is 2^29 streams, half the identifier space: 4.3
days for each connection at 1430 streams a second, and 14.9 hours at
10000 streams a second on one connection. The option accepts a positive
integer at or below 2^30 - 1, so no accepted value can reach the codec
bound.
Every rotation pays a TLS handshake and a cold HPACK table. A
deployment that lowers the value for another reason, such as a
periodic TLS key refresh, pays that cost at the rate it chooses.
""".
-spec max_streams_per_connection(map()) -> pos_integer().
max_streams_per_connection(Opts) ->
    maps:get(max_streams_per_connection, Opts, ?DEFAULT_MAX_STREAMS_PER_CONNECTION).

-doc """
Wire transport for a pool, derived from `tls` presence + `versions`:
  * `versions` contains `http3` — `quic`.
  * `tls` set — `ssl`.
  * neither — `tcp`.
""".
-spec pool_transport(map()) -> tcp | ssl | quic.
pool_transport(Opts) ->
    Versions = versions(Opts, []),
    case lists:member(http3, Versions) of
        true ->
            quic;
        false ->
            case tls(Opts) of
                undefined -> tcp;
                _ -> ssl
            end
    end.

-doc """
Wire transport for the first attempt of a request, derived from URL
scheme + `tls` presence + `versions`:
  * `https` URL with `http3` first in `versions` — `quic`.
  * `https` URL — `ssl`.
  * `http`  URL — `tcp`.
A `tls` map is meaningful only on `https` URLs; on `http` it is
ignored.
""".
-spec request_transport(nhttpc_url:http_url_info(), map()) -> tcp | ssl | quic.
request_transport(#{scheme := https}, Opts) ->
    case transports(Opts) of
        [quic | _] -> quic;
        [tcp | _] -> ssl
    end;
request_transport(#{scheme := http}, _Opts) ->
    tcp.

-doc """
The bounds of the HTTP/2 codec send queue on each pooled connection,
as the `t:nhttp_h2:settings/0` keys `max_send_buffer` and
`max_queued_streams`. A key the pool options do not name is absent, and
the codec applies its own default: 128 KiB of queued octets and a
quarter of the peer's concurrent stream cap.
The queue holds the octets of a body above the initial connection
window that the peer's credit cannot take yet. A body that meets either
bound is refused with the retryable `refused_stream` reason and
re-dispatched, so the bounds cap how much of a large body one
connection holds open, not how large a body the pool accepts.
""".
-spec send_queue_bounds(map()) -> nhttp_h2:settings().
send_queue_bounds(Opts) ->
    maps:with([max_send_buffer, max_queued_streams], Opts).

-doc """
Connection selection policy for multiplexed protocols. `pack` walks
the connections oldest first and takes the first one with a free
stream slot. `spread` keeps a round-robin cursor on the fast path and
the least-loaded connection on the manager path. The default is
`pack`, which is what RFC 9113 section 9.1 and RFC 9114 section 3.3
ask a client to do. The policy has no effect on HTTP/1.1, whose
checkout is exclusive.
""".
-spec stream_selection(map()) -> nhttpc:stream_selection().
stream_selection(Opts) ->
    maps:get(stream_selection, Opts, pack).

-doc """
Read a `timeouts.<Key>` slot with a built-in default. Use `timeout/3`
to override.
Defaults:
  * `connect`  — 5_000 ms
  * `request`  — 30_000 ms
  * `checkout` — 5_000 ms
  * `idle`     — 60_000 ms
""".
-spec timeout(connect | request | checkout | idle, map()) -> timeout().
timeout(Key, Opts) ->
    timeout(Key, Opts, default_timeout(Key)).

-spec timeout(connect | request | checkout | idle, map(), timeout()) ->
    timeout().
timeout(Key, #{timeouts := Ts}, Default) when is_map(Ts) ->
    maps:get(Key, Ts, Default);
timeout(_Key, _Opts, Default) ->
    Default.

-doc """
The `tls` sub-map, or `undefined` if no TLS configuration is present.
""".
-spec tls(map()) -> map() | undefined.
tls(Opts) ->
    maps:get(tls, Opts, undefined).

-doc """
The keys of `nhttp_sock:connect_opts()` that a `tls` option sets. The
options of `extra` override the named keys, `versions` becomes
`tls_versions`, and a key that `nhttp_sock` does not take is dropped.
""".
-spec tls_connect_opts(nhttpc:tls_opts()) -> nhttp_sock:connect_opts().
tls_connect_opts(Tls) ->
    Flat = lists:foldl(fun put_tls_option/2, maps:remove(extra, Tls), maps:get(extra, Tls, [])),
    maps:with(?TLS_CONNECT_KEYS, rename_tls_versions(Flat)).

-doc """
Check that the TLS versions of the `tls` option, `extra` included, are a
non-empty list of `'tlsv1.2'` and `'tlsv1.3'`.
""".
-spec validate_tls_versions(map()) -> ok | {error, {invalid_opts, {bad_tls_versions, term()}}}.
validate_tls_versions(#{tls := Tls}) when is_map(Tls) ->
    case tls_connect_opts(Tls) of
        #{tls_versions := Versions} -> check_tls_versions(Versions);
        #{} -> ok
    end;
validate_tls_versions(_Opts) ->
    ok.

-doc """
How a pool with these options finds HTTP/3: `direct`, the default,
connects over QUIC in the order of `versions`. `alt_svc` connects over
TCP and moves to the HTTP/3 alternative that the origin advertises.
""".
-spec http3_mode(map()) -> nhttpc:http3_mode().
http3_mode(Opts) ->
    maps:get(http3, Opts, direct).

-doc """
Versions list with default `[http2, http1_1]`. Use `versions/2` to
override the default (e.g. pool init that prefers a different order).
""".
-spec versions(map()) -> [nhttp_lib:version()].
versions(Opts) ->
    versions(Opts, [http2, http1_1]).

-spec versions(map(), [nhttp_lib:version()]) -> [nhttp_lib:version()].
versions(Opts, Default) ->
    maps:get(versions, Opts, Default).

-doc """
The transports of `versions`, in the order of the attempts: `quic` for
`http3` and `tcp` for the TCP versions, which share one TLS handshake
where ALPN chooses (RFC 7301). A transport appears one time in options
that passed `normalize/1` or `normalize_pool/1`.
""".
-spec transports(map()) -> [transport()].
transports(Opts) ->
    transport_runs([version_transport(Version) || Version <- versions(Opts)]).

-spec version_transport(nhttp_lib:version()) -> transport().
version_transport(http3) -> quic;
version_transport(http2) -> tcp;
version_transport(http1_1) -> tcp;
version_transport(http1_0) -> tcp.

-spec transport_runs([transport()]) -> [transport()].
transport_runs([Transport, Transport | Rest]) -> transport_runs([Transport | Rest]);
transport_runs([Transport | Rest]) -> [Transport | transport_runs(Rest)];
transport_runs([]) -> [].

-doc """
The ALPN tokens of the TCP versions in `Versions`, in their order:
`h2` for HTTP/2 and `http/1.1` for HTTP/1.1.
""".
-spec alpn([nhttp_lib:version()]) -> [binary()].
alpn(Versions) ->
    lists:filtermap(
        fun
            (http2) -> {true, <<"h2">>};
            (http1_1) -> {true, <<"http/1.1">>};
            (_) -> false
        end,
        Versions
    ).

%%%-----------------------------------------------------------------------------
%% INTERNAL — VALIDATION
%%%-----------------------------------------------------------------------------
-spec validate_cookie_jar(map()) -> check({bad_cookie_jar, term()}).
validate_cookie_jar(#{cookie_jar := Jar}) when is_reference(Jar) ->
    ok;
validate_cookie_jar(#{cookie_jar := Other}) ->
    {error, {invalid_opts, {bad_cookie_jar, Other}}};
validate_cookie_jar(_Opts) ->
    ok.

-spec check_tls_versions(term()) -> ok | {error, {invalid_opts, {bad_tls_versions, term()}}}.
check_tls_versions([_ | _] = Versions) ->
    case [V || V <- Versions, not lists:member(V, ?TLS_VERSIONS)] of
        [] -> ok;
        [_ | _] -> {error, {invalid_opts, {bad_tls_versions, Versions}}}
    end;
check_tls_versions(Versions) ->
    {error, {invalid_opts, {bad_tls_versions, Versions}}}.

-spec put_tls_option(ssl:tls_client_option(), map()) -> map().
put_tls_option({Key, Value}, Acc) ->
    Acc#{Key => Value};
put_tls_option(_Option, Acc) ->
    Acc.

-spec rename_tls_versions(map()) -> map().
rename_tls_versions(#{versions := Versions} = Opts) ->
    (maps:remove(versions, Opts))#{tls_versions => Versions};
rename_tls_versions(Opts) ->
    Opts.

-doc """
Refuse `versions` that put `http3` between two TCP versions with
`interleaved_versions`. The TCP versions share one TLS handshake, where
the server picks one of them by ALPN (RFC 7301 Section 3.2), so no TCP
version can be tried after QUIC on its own.
""".
-spec validate_versions_order(map()) -> check(interleaved_versions).
validate_versions_order(Opts) ->
    case transports(Opts) of
        [_, _, _ | _] -> {error, {invalid_opts, interleaved_versions}};
        _Transports -> ok
    end.

-doc """
Validate the `http3` option: `direct` or `alt_svc`, with `http3` in
`versions`. `alt_svc` is a pool option, and each refusal names the rule
it keeps:

- `alt_svc_outside_pools`: `oneshot` and `open/2` keep no Alt-Svc cache
  between requests (RFC 7838 Section 2.2).
- `alt_svc_without_tcp_version`: the client learns an alternative from
  the responses of the origin over TCP (RFC 9114 Section 3.1.1).
- `alt_svc_with_tcp_version_first`: a client that prefers TCP has no
  reason to move to an alternative (RFC 7838 Section 2.4).
- `alt_svc_with_proxy`: a client that uses a proxy does not connect to
  an alternative directly (RFC 7838 Section 2.4).
- `alt_svc_with_verify_none`: the client must have reasonable
  assurances that the alternative is valid for the origin, which a
  certificate check gives (RFC 7838 Section 2.1).
""".
-spec validate_http3(request | pool, map()) ->
    check({bad_http3, term()} | http3_not_in_versions | alt_svc_refusal()).
validate_http3(Kind, #{http3 := Mode} = Opts) ->
    maybe
        ok ?= check_http3_mode(Mode),
        ok ?= check_http3_listed(Opts),
        check_alt_svc(Kind, Mode, Opts)
    end;
validate_http3(_Kind, _Opts) ->
    ok.

-spec check_http3_mode(term()) -> check({bad_http3, term()}).
check_http3_mode(direct) -> ok;
check_http3_mode(alt_svc) -> ok;
check_http3_mode(Other) -> {error, {invalid_opts, {bad_http3, Other}}}.

-spec check_http3_listed(map()) -> check(http3_not_in_versions).
check_http3_listed(Opts) ->
    case lists:member(http3, versions(Opts)) of
        true -> ok;
        false -> {error, {invalid_opts, http3_not_in_versions}}
    end.

-spec check_alt_svc(request | pool, nhttpc:http3_mode(), map()) -> check(alt_svc_refusal()).
check_alt_svc(_Kind, direct, _Opts) ->
    ok;
check_alt_svc(request, alt_svc, _Opts) ->
    {error, {invalid_opts, alt_svc_outside_pools}};
check_alt_svc(pool, alt_svc, Opts) ->
    maybe
        ok ?= check_alt_svc_transports(transports(Opts)),
        ok ?= check_alt_svc_proxy(Opts),
        check_alt_svc_verify(tls(Opts))
    end.

-spec check_alt_svc_transports([transport()]) ->
    check(alt_svc_without_tcp_version | alt_svc_with_tcp_version_first).
check_alt_svc_transports([quic, tcp]) -> ok;
check_alt_svc_transports([quic]) -> {error, {invalid_opts, alt_svc_without_tcp_version}};
check_alt_svc_transports([tcp, quic]) -> {error, {invalid_opts, alt_svc_with_tcp_version_first}}.

-spec check_alt_svc_proxy(map()) -> check(alt_svc_with_proxy).
check_alt_svc_proxy(#{proxy := _Proxy}) -> {error, {invalid_opts, alt_svc_with_proxy}};
check_alt_svc_proxy(#{}) -> ok.

-spec check_alt_svc_verify(map() | undefined) -> check(alt_svc_with_verify_none).
check_alt_svc_verify(#{verify := verify_none}) ->
    {error, {invalid_opts, alt_svc_with_verify_none}};
check_alt_svc_verify(_Tls) ->
    ok.

-doc """
Refuse the `tls` keys that a QUIC connect cannot honor when `versions`
holds `http3`. The nquic client presents no client certificate, and it
takes the server name and the host name check from the connect host.
`versions` and `alpn_advertised_protocols` pass, because QUIC fixes
TLS 1.3 and the `h3` token, and a TCP connect still uses them.
""".
-spec validate_http3_tls(map()) -> check({http3_tls_option, atom()}).
validate_http3_tls(#{versions := Versions, tls := Tls}) when is_map(Tls) ->
    case lists:member(http3, Versions) of
        true -> refuse_http3_tls_keys(maps:keys(Tls), Tls);
        false -> ok
    end;
validate_http3_tls(_Opts) ->
    ok.

-spec refuse_http3_tls_keys([atom()], map()) -> check({http3_tls_option, atom()}).
refuse_http3_tls_keys([Key | Rest], Tls) ->
    maybe
        ok ?= refuse_http3_tls_key(Key, Tls),
        refuse_http3_tls_keys(Rest, Tls)
    end;
refuse_http3_tls_keys([], _Tls) ->
    ok.

-spec refuse_http3_tls_key(atom(), map()) -> check({http3_tls_option, atom()}).
refuse_http3_tls_key(extra, #{extra := []}) ->
    ok;
refuse_http3_tls_key(Key, _Tls) when
    Key =:= certfile;
    Key =:= keyfile;
    Key =:= certs_keys;
    Key =:= server_name_indication;
    Key =:= wildcard_hostname;
    Key =:= supported_groups;
    Key =:= extra
->
    {error, {invalid_opts, {http3_tls_option, Key}}};
refuse_http3_tls_key(_Key, _Tls) ->
    ok.

-spec validate_keys(map(), [atom()]) -> check({unknown, term()}).
validate_keys(Opts, Allowed) ->
    check_keys(maps:next(maps:iterator(Opts)), Allowed).

-spec check_keys({term(), term(), maps:iterator()} | none, [atom()]) -> check({unknown, term()}).
check_keys({Key, _Value, Iterator}, Allowed) ->
    case lists:member(Key, Allowed) of
        true -> check_keys(maps:next(Iterator), Allowed);
        false -> {error, {invalid_opts, {unknown, Key}}}
    end;
check_keys(none, _Allowed) ->
    ok.

-spec validate_max_streams_per_connection(map()) ->
    check({bad_max_streams_per_connection, term()}).
validate_max_streams_per_connection(#{max_streams_per_connection := N}) when
    is_integer(N), N > 0, N =< ?MAX_STREAMS_PER_CONNECTION_BOUND
->
    ok;
validate_max_streams_per_connection(#{max_streams_per_connection := Other}) ->
    {error, {invalid_opts, {bad_max_streams_per_connection, Other}}};
validate_max_streams_per_connection(_Opts) ->
    ok.

-spec validate_send_queue_bounds(map()) -> check({bad_send_queue_bound, atom(), term()}).
validate_send_queue_bounds(Opts) ->
    check_send_queue_bounds(maps:next(maps:iterator(send_queue_bounds(Opts)))).

-spec check_send_queue_bounds({atom(), term(), maps:iterator()} | none) ->
    check({bad_send_queue_bound, atom(), term()}).
check_send_queue_bounds({_Key, infinity, Iterator}) ->
    check_send_queue_bounds(maps:next(Iterator));
check_send_queue_bounds({_Key, N, Iterator}) when is_integer(N), N > 0 ->
    check_send_queue_bounds(maps:next(Iterator));
check_send_queue_bounds({Key, Other, _Iterator}) ->
    {error, {invalid_opts, {bad_send_queue_bound, Key, Other}}};
check_send_queue_bounds(none) ->
    ok.

-spec validate_stream_selection(map()) -> check({bad_stream_selection, term()}).
validate_stream_selection(#{stream_selection := S}) when S =:= pack; S =:= spread ->
    ok;
validate_stream_selection(#{stream_selection := Other}) ->
    {error, {invalid_opts, {bad_stream_selection, Other}}};
validate_stream_selection(_Opts) ->
    ok.

%%%-----------------------------------------------------------------------------
%% INTERNAL — KEY WHITELISTS
%%%-----------------------------------------------------------------------------
-spec pool_keys() -> [atom()].
pool_keys() ->
    [
        connection_sweep_interval,
        host,
        http3,
        idle_timeout,
        max_connection_age,
        max_overflow,
        max_pending_requests,
        max_queued_streams,
        max_send_buffer,
        max_streams_per_connection,
        otel,
        port,
        proxy,
        reconnect_backoff_base,
        reconnect_backoff_max,
        size,
        stream_selection,
        timeouts,
        tls,
        versions
    ].

-spec request_keys() -> [atom()].
request_keys() ->
    [
        body_from,
        body_to,
        compress,
        consume_initial,
        consume_low_water,
        cookie_jar,
        decompress,
        fold_init,
        follow_redirects,
        headers,
        http3,
        max_header_size,
        max_headers_count,
        max_redirects,
        max_response_size,
        on_download_progress,
        on_upload_progress,
        otel,
        proxy,
        redirect_policy,
        retry,
        timeouts,
        tls,
        versions,
        via,
        ws
    ].

%%%-----------------------------------------------------------------------------
%% INTERNAL — DEFAULTS
%%%-----------------------------------------------------------------------------
-spec default_timeout(connect | request | checkout | idle) -> timeout().
default_timeout(connect) -> ?DEFAULT_CONNECT_TIMEOUT;
default_timeout(request) -> ?DEFAULT_REQUEST_TIMEOUT;
default_timeout(checkout) -> ?DEFAULT_CHECKOUT_TIMEOUT;
default_timeout(idle) -> ?DEFAULT_IDLE_TIMEOUT.
