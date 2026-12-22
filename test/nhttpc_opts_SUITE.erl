%%%-----------------------------------------------------------------------------
%%% @doc Unit tests for `nhttpc_opts:normalize/1`, transport derivation,
%%% accessors, and unknown-key rejection. The 1.0 surface accepts only
%%% the canonical vocabulary; the pre-1.0 key shapes are not recognised.
%%% @end
%%%-----------------------------------------------------------------------------
-module(nhttpc_opts_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("stdlib/include/assert.hrl").

-export([
    all/0,
    suite/0,
    groups/0
]).

-export([
    transport_opt_derived_from_scheme/1,
    pool_transport_derived_from_tls/1,
    pool_transport_quic_when_h3_in_versions/1,
    unknown_opt_returns_invalid_opts/1,
    unknown_pool_opt_returns_invalid_opts/1,
    pre_1_0_timeout_key_is_unknown/1,
    pre_1_0_protocols_key_is_unknown/1,
    pre_1_0_ssl_options_key_is_unknown/1,
    pre_1_0_transport_key_is_unknown/1,
    pre_1_0_stream_to_key_is_unknown/1,
    conn_h2_codec_bound_is_unreachable_by_default/1,
    tls_versions_outside_tls12_and_tls13_are_refused/1,
    tls_connect_opts_renames_versions/1,
    tls_connect_opts_extra_overrides_named_keys/1,
    timeout_accessor_uses_default/1,
    timeout_accessor_reads_canonical/1,
    versions_accessor_default/1,
    versions_with_quic_between_tcp_versions_are_refused/1,
    http3_option_takes_direct_or_alt_svc/1,
    http3_option_needs_http3_in_versions/1,
    alt_svc_is_refused_outside_pools/1,
    alt_svc_needs_http3_first_and_a_tcp_version/1,
    alt_svc_is_refused_with_a_proxy/1,
    alt_svc_is_refused_without_certificate_checks/1,
    transports_follow_versions_order/1
]).

suite() ->
    [{timetrap, {seconds, 10}}].

all() ->
    [
        {group, transport_derivation},
        {group, validation},
        {group, tls_connect_opts},
        {group, accessors},
        {group, http3_option}
    ].

groups() ->
    [
        {transport_derivation, [parallel], [
            transport_opt_derived_from_scheme,
            pool_transport_derived_from_tls,
            pool_transport_quic_when_h3_in_versions
        ]},
        {validation, [parallel], [
            unknown_opt_returns_invalid_opts,
            unknown_pool_opt_returns_invalid_opts,
            pre_1_0_timeout_key_is_unknown,
            pre_1_0_protocols_key_is_unknown,
            pre_1_0_ssl_options_key_is_unknown,
            pre_1_0_transport_key_is_unknown,
            pre_1_0_stream_to_key_is_unknown,
            conn_h2_codec_bound_is_unreachable_by_default,
            tls_versions_outside_tls12_and_tls13_are_refused
        ]},
        {tls_connect_opts, [parallel], [
            tls_connect_opts_renames_versions,
            tls_connect_opts_extra_overrides_named_keys
        ]},
        {accessors, [parallel], [
            timeout_accessor_uses_default,
            timeout_accessor_reads_canonical,
            versions_accessor_default
        ]},
        {http3_option, [parallel], [
            versions_with_quic_between_tcp_versions_are_refused,
            http3_option_takes_direct_or_alt_svc,
            http3_option_needs_http3_in_versions,
            alt_svc_is_refused_outside_pools,
            alt_svc_needs_http3_first_and_a_tcp_version,
            alt_svc_is_refused_with_a_proxy,
            alt_svc_is_refused_without_certificate_checks,
            transports_follow_versions_order
        ]}
    ].

%%%-----------------------------------------------------------------------------
%%% TRANSPORT DERIVATION TESTS
%%%-----------------------------------------------------------------------------

transport_opt_derived_from_scheme(_Config) ->
    ?assertEqual(
        ssl,
        nhttpc_opts:request_transport(#{scheme => https, host => <<"x">>, port => 443}, #{})
    ),
    ?assertEqual(
        tcp,
        nhttpc_opts:request_transport(#{scheme => http, host => <<"x">>, port => 80}, #{})
    ),
    ?assertEqual(
        quic,
        nhttpc_opts:request_transport(
            #{scheme => https, host => <<"x">>, port => 443},
            #{versions => [http3]}
        )
    ).

pool_transport_derived_from_tls(_Config) ->
    ?assertEqual(tcp, nhttpc_opts:pool_transport(#{})),
    ?assertEqual(ssl, nhttpc_opts:pool_transport(#{tls => #{verify => verify_peer}})).

pool_transport_quic_when_h3_in_versions(_Config) ->
    ?assertEqual(
        quic,
        nhttpc_opts:pool_transport(#{versions => [http3]})
    ).

%%%-----------------------------------------------------------------------------
%%% VALIDATION TESTS
%%%-----------------------------------------------------------------------------

unknown_opt_returns_invalid_opts(_Config) ->
    Result = nhttpc_opts:normalize(#{not_a_real_opt => 1}),
    ?assertMatch({error, {invalid_opts, {unknown, not_a_real_opt}}}, Result).

unknown_pool_opt_returns_invalid_opts(_Config) ->
    Result = nhttpc_opts:normalize_pool(
        #{host => <<"x">>, port => 443, mystery => yes}
    ),
    ?assertMatch({error, {invalid_opts, {unknown, mystery}}}, Result).

%% `nhttp_h2:open_stream/1` refuses an id above 2^31 - 1, which is the
%% 2^30th stream of a connection. The default threshold and the option
%% bound both sit below that, so `stream_ids_exhausted` cannot fire under
%% any accepted configuration.
conn_h2_codec_bound_is_unreachable_by_default(_Config) ->
    CodecBound = 1 bsl 30,
    Default = nhttpc_opts:max_streams_per_connection(#{}),
    ?assert(Default > 0),
    ?assert(Default < CodecBound),
    Base = #{host => <<"x">>, port => 443},
    ?assertMatch(
        {ok, _},
        nhttpc_opts:normalize_pool(Base#{max_streams_per_connection => CodecBound - 1})
    ),
    ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(Base#{max_streams_per_connection => 1})),
    ?assertEqual(
        CodecBound - 1,
        nhttpc_opts:max_streams_per_connection(#{max_streams_per_connection => CodecBound - 1})
    ),
    lists:foreach(
        fun(Bad) ->
            ?assertEqual(
                {error, {invalid_opts, {bad_max_streams_per_connection, Bad}}},
                nhttpc_opts:normalize_pool(Base#{max_streams_per_connection => Bad})
            )
        end,
        [CodecBound, CodecBound + 1, 0, -1, infinity, <<"1">>]
    ).

tls_versions_outside_tls12_and_tls13_are_refused(_Config) ->
    Pool = #{host => <<"x">>, port => 443},
    lists:foreach(
        fun(Versions) ->
            Opts = #{tls => #{versions => Versions}},
            ?assertMatch({ok, _}, nhttpc_opts:normalize(Opts)),
            ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(maps:merge(Pool, Opts)))
        end,
        [['tlsv1.2'], ['tlsv1.3'], ['tlsv1.3', 'tlsv1.2']]
    ),
    lists:foreach(
        fun({Tls, Bad}) ->
            Expected = {error, {invalid_opts, {bad_tls_versions, Bad}}},
            ?assertEqual(Expected, nhttpc_opts:normalize(#{tls => Tls})),
            ?assertEqual(Expected, nhttpc_opts:normalize_pool(Pool#{tls => Tls}))
        end,
        [
            {#{versions => ['tlsv1.1']}, ['tlsv1.1']},
            {#{versions => ['tlsv1.2', 'tlsv1.1']}, ['tlsv1.2', 'tlsv1.1']},
            {#{versions => []}, []},
            {#{versions => 'tlsv1.3'}, 'tlsv1.3'},
            {#{versions => ['tlsv1.3'], extra => [{versions, [tlsv1]}]}, [tlsv1]}
        ]
    ).

tls_connect_opts_renames_versions(_Config) ->
    ?assertEqual(
        #{tls_versions => ['tlsv1.3'], cacertfile => "ca.pem"},
        nhttpc_opts:tls_connect_opts(#{versions => ['tlsv1.3'], cacertfile => "ca.pem"})
    ).

tls_connect_opts_extra_overrides_named_keys(_Config) ->
    Tls = #{
        versions => ['tlsv1.2'],
        verify => verify_peer,
        extra => [
            {versions, ['tlsv1.3']},
            {verify, verify_none},
            {nodelay, true},
            {depth, 3},
            inet6
        ]
    },
    ?assertEqual(
        #{tls_versions => ['tlsv1.3'], verify => verify_none, nodelay => true},
        nhttpc_opts:tls_connect_opts(Tls)
    ).

pre_1_0_timeout_key_is_unknown(_Config) ->
    ?assertMatch(
        {error, {invalid_opts, {unknown, timeout}}},
        nhttpc_opts:normalize(#{timeout => 5000})
    ),
    ?assertMatch(
        {error, {invalid_opts, {unknown, recv_timeout}}},
        nhttpc_opts:normalize(#{recv_timeout => 5000})
    ),
    ?assertMatch(
        {error, {invalid_opts, {unknown, connect_timeout}}},
        nhttpc_opts:normalize(#{connect_timeout => 5000})
    ).

pre_1_0_protocols_key_is_unknown(_Config) ->
    ?assertMatch(
        {error, {invalid_opts, {unknown, protocols}}},
        nhttpc_opts:normalize(#{protocols => [http2, http1_1]})
    ).

pre_1_0_ssl_options_key_is_unknown(_Config) ->
    ?assertMatch(
        {error, {invalid_opts, {unknown, ssl_options}}},
        nhttpc_opts:normalize(#{ssl_options => [{verify, verify_none}]})
    ).

pre_1_0_transport_key_is_unknown(_Config) ->
    ?assertMatch(
        {error, {invalid_opts, {unknown, transport}}},
        nhttpc_opts:normalize(#{transport => ssl})
    ).

pre_1_0_stream_to_key_is_unknown(_Config) ->
    ?assertMatch(
        {error, {invalid_opts, {unknown, stream_to}}},
        nhttpc_opts:normalize(#{stream_to => "/tmp/out.bin"})
    ).

%%%-----------------------------------------------------------------------------
%%% ACCESSOR TESTS
%%%-----------------------------------------------------------------------------

timeout_accessor_uses_default(_Config) ->
    ?assertEqual(30000, nhttpc_opts:timeout(request, #{})),
    ?assertEqual(5000, nhttpc_opts:timeout(connect, #{})),
    ?assertEqual(5000, nhttpc_opts:timeout(checkout, #{})),
    ?assertEqual(60000, nhttpc_opts:timeout(idle, #{})).

timeout_accessor_reads_canonical(_Config) ->
    Opts = #{timeouts => #{request => 1234, connect => 999}},
    ?assertEqual(1234, nhttpc_opts:timeout(request, Opts)),
    ?assertEqual(999, nhttpc_opts:timeout(connect, Opts)),
    %% Missing key falls back to default.
    ?assertEqual(5000, nhttpc_opts:timeout(checkout, Opts)).

versions_accessor_default(_Config) ->
    ?assertEqual([http2, http1_1], nhttpc_opts:versions(#{})),
    ?assertEqual([http3], nhttpc_opts:versions(#{versions => [http3]})).

%%%-----------------------------------------------------------------------------
%%% HTTP3 OPTION TESTS
%%%-----------------------------------------------------------------------------

versions_with_quic_between_tcp_versions_are_refused(_Config) ->
    Pool = #{host => <<"x">>, port => 443},
    lists:foreach(
        fun(Versions) ->
            Opts = #{versions => Versions},
            case is_interleaved(Versions) of
                true ->
                    Expected = {error, {invalid_opts, interleaved_versions}},
                    ?assertEqual(Expected, nhttpc_opts:normalize(Opts)),
                    ?assertEqual(Expected, nhttpc_opts:normalize_pool(maps:merge(Pool, Opts)));
                false ->
                    ?assertMatch({ok, _}, nhttpc_opts:normalize(Opts)),
                    ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(maps:merge(Pool, Opts)))
            end
        end,
        ordered_subsets([http3, http2, http1_1])
    ).

http3_option_takes_direct_or_alt_svc(_Config) ->
    Pool = discovery_pool_opts(),
    ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(Pool#{http3 => direct})),
    ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(Pool#{http3 => alt_svc})),
    ?assertMatch({ok, _}, nhttpc_opts:normalize(#{versions => [http3], http3 => direct})),
    lists:foreach(
        fun(Bad) ->
            Expected = {error, {invalid_opts, {bad_http3, Bad}}},
            ?assertEqual(Expected, nhttpc_opts:normalize_pool(Pool#{http3 => Bad})),
            ?assertEqual(Expected, nhttpc_opts:normalize(#{versions => [http3], http3 => Bad}))
        end,
        [true, prior_knowledge, <<"alt_svc">>]
    ).

http3_option_needs_http3_in_versions(_Config) ->
    Expected = {error, {invalid_opts, http3_not_in_versions}},
    Pool = #{host => <<"x">>, port => 443},
    lists:foreach(
        fun(Opts) ->
            ?assertEqual(Expected, nhttpc_opts:normalize(Opts)),
            ?assertEqual(Expected, nhttpc_opts:normalize_pool(maps:merge(Pool, Opts)))
        end,
        [#{http3 => direct}, #{versions => [http2, http1_1], http3 => direct}]
    ),
    ?assertEqual(Expected, nhttpc_opts:normalize_pool(Pool#{http3 => alt_svc})).

alt_svc_is_refused_outside_pools(_Config) ->
    ?assertEqual(
        {error, {invalid_opts, alt_svc_outside_pools}},
        nhttpc_opts:normalize(#{versions => [http3, http2], http3 => alt_svc})
    ).

alt_svc_needs_http3_first_and_a_tcp_version(_Config) ->
    Pool = discovery_pool_opts(),
    ?assertEqual(
        {error, {invalid_opts, alt_svc_without_tcp_version}},
        nhttpc_opts:normalize_pool(Pool#{versions => [http3], http3 => alt_svc})
    ),
    lists:foreach(
        fun(Versions) ->
            ?assertEqual(
                {error, {invalid_opts, alt_svc_with_tcp_version_first}},
                nhttpc_opts:normalize_pool(Pool#{versions => Versions, http3 => alt_svc})
            )
        end,
        [[http2, http3], [http1_1, http3], [http2, http1_1, http3]]
    ),
    ?assertMatch(
        {ok, _},
        nhttpc_opts:normalize_pool(Pool#{versions => [http3, http2, http1_1], http3 => alt_svc})
    ).

alt_svc_is_refused_with_a_proxy(_Config) ->
    Pool = discovery_pool_opts(),
    Proxy = #{host => <<"proxy">>, port => 3128},
    ?assertEqual(
        {error, {invalid_opts, alt_svc_with_proxy}},
        nhttpc_opts:normalize_pool(Pool#{http3 => alt_svc, proxy => Proxy})
    ),
    ?assertMatch({ok, _}, nhttpc_opts:normalize_pool(Pool#{http3 => direct, proxy => Proxy})).

alt_svc_is_refused_without_certificate_checks(_Config) ->
    Pool = discovery_pool_opts(),
    ?assertEqual(
        {error, {invalid_opts, alt_svc_with_verify_none}},
        nhttpc_opts:normalize_pool(Pool#{http3 => alt_svc, tls => #{verify => verify_none}})
    ),
    ?assertMatch(
        {ok, _},
        nhttpc_opts:normalize_pool(Pool#{http3 => alt_svc, tls => #{verify => verify_peer}})
    ),
    ?assertMatch(
        {ok, _},
        nhttpc_opts:normalize_pool(Pool#{http3 => direct, tls => #{verify => verify_none}})
    ).

transports_follow_versions_order(_Config) ->
    ?assertEqual([tcp], nhttpc_opts:transports(#{})),
    ?assertEqual([quic], nhttpc_opts:transports(#{versions => [http3]})),
    ?assertEqual([tcp], nhttpc_opts:transports(#{versions => [http1_1, http2]})),
    ?assertEqual([quic, tcp], nhttpc_opts:transports(#{versions => [http3, http2, http1_1]})),
    ?assertEqual([tcp, quic], nhttpc_opts:transports(#{versions => [http2, http1_1, http3]})).

discovery_pool_opts() ->
    #{host => <<"x">>, port => 443, versions => [http3, http2]}.

ordered_subsets(Items) ->
    [Perm || Subset <- subsets(Items), Subset =/= [], Perm <- permutations(Subset)].

subsets([]) -> [[]];
subsets([Item | Rest]) -> [S || Sub <- subsets(Rest), S <- [[Item | Sub], Sub]].

permutations([]) -> [[]];
permutations(Items) -> [[Item | Perm] || Item <- Items, Perm <- permutations(Items -- [Item])].

is_interleaved(Versions) ->
    case lists:splitwith(fun(Version) -> Version =/= http3 end, Versions) of
        {[_ | _], [http3, _ | _]} -> true;
        _ -> false
    end.
