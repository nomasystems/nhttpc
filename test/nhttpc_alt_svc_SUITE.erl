-module(nhttpc_alt_svc_SUITE).

-moduledoc """
Tests for `nhttpc_alt_svc`: the `Alt-Svc` field parser (RFC 7838
Section 3), the tracker that a connection keeps, and the alternative
cache of a pool.
""".

-include_lib("stdlib/include/assert.hrl").
-include_lib("triq/include/triq.hrl").

-export([all/0, groups/0]).

-export([
    parse_one_alternative/1,
    parse_list_and_parameters/1,
    parse_clear/1,
    parse_clear_among_values_clears/1,
    parse_skips_empty_elements/1,
    parse_ma_rules/1,
    parse_quoted_parameter_value/1,
    parse_ipv6_host/1,
    parse_refuses_bad_syntax/1,
    parse_refuses_a_value_above_the_bound/1
]).

-export([
    tracker_reports_a_new_value/1,
    tracker_is_quiet_on_the_same_value/1,
    tracker_reports_again_after_half_the_freshness/1,
    tracker_ignores_a_response_without_the_field/1,
    tracker_joins_repeated_lines/1,
    tracker_subtracts_age/1,
    tracker_reads_stale_as_none/1,
    tracker_reads_an_invalid_age_as_zero/1,
    tracker_keeps_only_h3_on_the_origin_host/1,
    tracker_reports_clear_as_none/1,
    tracker_ignores_an_invalid_value/1,
    tracker_ignores_the_field_of_a_421/1,
    tracker_reports_a_421_on_quic_as_failure/1
]).

-export([
    cache_takes_the_latest_event/1,
    cache_keeps_quic_failed/1,
    pick_honours_the_deadline/1,
    alt_used_names_the_origin_host_and_the_port/1
]).

-export([
    prop_parse_never_crashes_and_makes_no_atom/1,
    prop_rendered_alternatives_round_trip/1
]).

all() ->
    [{group, parse}, {group, tracker}, {group, cache}, {group, properties}].

groups() ->
    [
        {parse, [parallel], [
            parse_one_alternative,
            parse_list_and_parameters,
            parse_clear,
            parse_clear_among_values_clears,
            parse_skips_empty_elements,
            parse_ma_rules,
            parse_quoted_parameter_value,
            parse_ipv6_host,
            parse_refuses_bad_syntax,
            parse_refuses_a_value_above_the_bound
        ]},
        {tracker, [parallel], [
            tracker_reports_a_new_value,
            tracker_is_quiet_on_the_same_value,
            tracker_reports_again_after_half_the_freshness,
            tracker_ignores_a_response_without_the_field,
            tracker_joins_repeated_lines,
            tracker_subtracts_age,
            tracker_reads_stale_as_none,
            tracker_reads_an_invalid_age_as_zero,
            tracker_keeps_only_h3_on_the_origin_host,
            tracker_reports_clear_as_none,
            tracker_ignores_an_invalid_value,
            tracker_ignores_the_field_of_a_421,
            tracker_reports_a_421_on_quic_as_failure
        ]},
        {cache, [parallel], [
            cache_takes_the_latest_event,
            cache_keeps_quic_failed,
            pick_honours_the_deadline,
            alt_used_names_the_origin_host_and_the_port
        ]},
        {properties, [], [
            prop_parse_never_crashes_and_makes_no_atom,
            prop_rendered_alternatives_round_trip
        ]}
    ].

-define(DAY, 86400).
-define(NOW, 1000000).
-define(MAX_ALTERNATIVES, 20).

%%%-----------------------------------------------------------------------------
%%% PARSE
%%%-----------------------------------------------------------------------------

parse_one_alternative(_Config) ->
    ?assertEqual(
        {ok, [#{protocol => <<"h3">>, host => <<>>, port => 443, ma => ?DAY}]},
        nhttpc_alt_svc:parse(<<"h3=\":443\"">>)
    ).

parse_list_and_parameters(_Config) ->
    ?assertEqual(
        {ok, [
            #{protocol => <<"h3">>, host => <<>>, port => 8443, ma => 60},
            #{protocol => <<"h2">>, host => <<"alt.example">>, port => 443, ma => ?DAY}
        ]},
        nhttpc_alt_svc:parse(
            <<"h3=\":8443\"; ma=60;persist=1 ,\th2=\"alt.example:443\"">>
        )
    ).

parse_clear(_Config) ->
    ?assertEqual({ok, clear}, nhttpc_alt_svc:parse(<<"clear">>)),
    ?assertEqual({ok, clear}, nhttpc_alt_svc:parse(<<" clear\t">>)),
    ?assertEqual({error, invalid}, nhttpc_alt_svc:parse(<<"Clear">>)).

parse_clear_among_values_clears(_Config) ->
    ?assertEqual({ok, clear}, nhttpc_alt_svc:parse(<<"h3=\":443\", clear">>)).

parse_skips_empty_elements(_Config) ->
    ?assertEqual(
        {ok, [#{protocol => <<"h3">>, host => <<>>, port => 443, ma => ?DAY}]},
        nhttpc_alt_svc:parse(<<", ,h3=\":443\",,">>)
    ).

parse_ma_rules(_Config) ->
    ?assertMatch({ok, [#{ma := 60}]}, nhttpc_alt_svc:parse(<<"h3=\":443\"; ma=\"60\"">>)),
    ?assertMatch({ok, [#{ma := 60}]}, nhttpc_alt_svc:parse(<<"h3=\":443\"; ma=60; ma=5">>)),
    ?assertMatch({ok, [#{ma := ?DAY}]}, nhttpc_alt_svc:parse(<<"h3=\":443\"; ma=soon">>)),
    ?assertMatch({ok, [#{ma := 0}]}, nhttpc_alt_svc:parse(<<"h3=\":443\"; ma=0">>)),
    ?assertMatch(
        {ok, [#{ma := 2147483648}]},
        nhttpc_alt_svc:parse(<<"h3=\":443\"; ma=99999999999999999999">>)
    ).

parse_quoted_parameter_value(_Config) ->
    ?assertMatch(
        {ok, [#{port := 443}, #{port := 444}]},
        nhttpc_alt_svc:parse(<<"h3=\":443\"; note=\"a\\\"b, c\", h3=\":444\"">>)
    ),
    ?assertMatch(
        {ok, [#{host := <<"alt.example">>}]},
        nhttpc_alt_svc:parse(<<"h3=\"alt\\.example:443\"">>)
    ).

parse_ipv6_host(_Config) ->
    ?assertMatch(
        {ok, [#{host := <<"[::1]">>, port := 8443}]},
        nhttpc_alt_svc:parse(<<"h3=\"[::1]:8443\"">>)
    ).

parse_refuses_bad_syntax(_Config) ->
    lists:foreach(
        fun(Value) ->
            ?assertEqual({error, invalid}, nhttpc_alt_svc:parse(Value), Value)
        end,
        [
            <<>>,
            <<"   ">>,
            <<"h3">>,
            <<"h3=:443">>,
            <<"h3=\":\"">>,
            <<"h3=\"443\"">>,
            <<"h3=\":65536\"">>,
            <<"h3=\":0\"">>,
            <<"h3=\":44a\"">>,
            <<"h3=\":443">>,
            <<"h3=\":443\" x">>,
            <<"h3=\":443\";">>,
            <<"h3=\":443\"; ma">>,
            <<"h3=\":443\"; ma=">>,
            <<"=\":443\"">>,
            <<"h3=\":443\" h2=\":443\"">>,
            <<"h3=\":443\"; =1">>,
            <<"h3=\":443\x7f\"">>,
            <<"clear clear">>
        ]
    ).

parse_refuses_a_value_above_the_bound(_Config) ->
    One = <<"h3=\":443\", ">>,
    Long = binary:copy(One, 4096 div byte_size(One) + 1),
    ?assertEqual({error, invalid}, nhttpc_alt_svc:parse(Long)).

%%%-----------------------------------------------------------------------------
%%% TRACKER
%%%-----------------------------------------------------------------------------

tracker_reports_a_new_value(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    ?assertMatch(
        {report, {h3, 8443, Deadline}, _} when Deadline =:= ?NOW + 60000,
        nhttpc_alt_svc:observe(200, alt_svc(<<"h3=\":8443\"; ma=60">>), ?NOW, T0)
    ).

tracker_is_quiet_on_the_same_value(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Headers = alt_svc(<<"h3=\":8443\"; ma=60">>),
    {report, _, T1} = nhttpc_alt_svc:observe(200, Headers, ?NOW, T0),
    ?assertMatch({quiet, _}, nhttpc_alt_svc:observe(200, Headers, ?NOW + 29999, T1)).

tracker_reports_again_after_half_the_freshness(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Headers = alt_svc(<<"h3=\":8443\"; ma=60">>),
    {report, _, T1} = nhttpc_alt_svc:observe(200, Headers, ?NOW, T0),
    Later = ?NOW + 30000,
    ?assertMatch(
        {report, {h3, 8443, Deadline}, _} when Deadline =:= Later + 60000,
        nhttpc_alt_svc:observe(200, Headers, Later, T1)
    ).

tracker_ignores_a_response_without_the_field(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    {report, _, T1} = nhttpc_alt_svc:observe(200, alt_svc(<<"h3=\":8443\"">>), ?NOW, T0),
    ?assertMatch({quiet, _}, nhttpc_alt_svc:observe(200, [], ?NOW, T1)).

tracker_joins_repeated_lines(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Headers = [
        {<<"alt-svc">>, <<"h2=\"other.example:443\"">>},
        {<<"content-type">>, <<"text/plain">>},
        {<<"Alt-Svc">>, <<"h3=\":8443\"">>}
    ],
    ?assertMatch({report, {h3, 8443, _}, _}, nhttpc_alt_svc:observe(200, Headers, ?NOW, T0)).

tracker_subtracts_age(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Headers = [{<<"age">>, <<"20">>} | alt_svc(<<"h3=\":8443\"; ma=60">>)],
    ?assertMatch(
        {report, {h3, 8443, Deadline}, _} when Deadline =:= ?NOW + 40000,
        nhttpc_alt_svc:observe(200, Headers, ?NOW, T0)
    ).

tracker_reads_stale_as_none(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Aged = [{<<"age">>, <<"60">>} | alt_svc(<<"h3=\":8443\"; ma=60">>)],
    ?assertMatch({report, none, _}, nhttpc_alt_svc:observe(200, Aged, ?NOW, T0)),
    Zero = alt_svc(<<"h3=\":8443\"; ma=0">>),
    ?assertMatch({report, none, _}, nhttpc_alt_svc:observe(200, Zero, ?NOW, T0)).

tracker_reads_an_invalid_age_as_zero(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    Headers = [{<<"age">>, <<"-5">>} | alt_svc(<<"h3=\":8443\"; ma=60">>)],
    ?assertMatch(
        {report, {h3, 8443, Deadline}, _} when Deadline =:= ?NOW + 60000,
        nhttpc_alt_svc:observe(200, Headers, ?NOW, T0)
    ).

tracker_keeps_only_h3_on_the_origin_host(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"Origin.Example">>, tcp),
    Observe = fun(Value) -> element(2, nhttpc_alt_svc:observe(200, alt_svc(Value), ?NOW, T0)) end,
    ?assertEqual(none, Observe(<<"h3=\"other.example:443\"">>)),
    ?assertEqual(none, Observe(<<"h2=\":443\"">>)),
    ?assertEqual(none, Observe(<<"h3-29=\":443\", H3=\":443\"">>)),
    ?assertMatch({h3, 444, _}, Observe(<<"h3=\"other.example:443\", h3=\"origin.EXAMPLE:444\"">>)),
    ?assertMatch({h3, 445, _}, Observe(<<"h2=\":443\", h3=\":445\", h3=\":446\"">>)),
    V6 = nhttpc_alt_svc:tracker(<<"::1">>, tcp),
    ?assertMatch(
        {report, {h3, 447, _}, _},
        nhttpc_alt_svc:observe(200, alt_svc(<<"h3=\"[::1]:447\"">>), ?NOW, V6)
    ).

tracker_reports_clear_as_none(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, quic),
    {report, _, T1} = nhttpc_alt_svc:observe(200, alt_svc(<<"h3=\":8443\"">>), ?NOW, T0),
    ?assertMatch({report, none, _}, nhttpc_alt_svc:observe(200, alt_svc(<<"clear">>), ?NOW, T1)).

tracker_ignores_an_invalid_value(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    {report, _, T1} = nhttpc_alt_svc:observe(200, alt_svc(<<"h3=\":8443\"">>), ?NOW, T0),
    ?assertMatch({quiet, _}, nhttpc_alt_svc:observe(200, alt_svc(<<"h3=:8443">>), ?NOW, T1)).

tracker_ignores_the_field_of_a_421(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, tcp),
    ?assertMatch({quiet, _}, nhttpc_alt_svc:observe(421, alt_svc(<<"h3=\":8443\"">>), ?NOW, T0)).

tracker_reports_a_421_on_quic_as_failure(_Config) ->
    T0 = nhttpc_alt_svc:tracker(<<"origin.example">>, quic),
    ?assertMatch(
        {report, quic_failed, _},
        nhttpc_alt_svc:observe(421, alt_svc(<<"h3=\":8443\"">>), ?NOW, T0)
    ),
    ?assertMatch({report, quic_failed, _}, nhttpc_alt_svc:observe(421, [], ?NOW, T0)).

%%%-----------------------------------------------------------------------------
%%% CACHE
%%%-----------------------------------------------------------------------------

cache_takes_the_latest_event(_Config) ->
    C0 = no_alternative,
    C1 = nhttpc_alt_svc:update({h3, 8443, ?NOW}, C0),
    ?assertEqual({alternative, 8443, ?NOW}, C1),
    C2 = nhttpc_alt_svc:update({h3, 9443, ?NOW + 1}, C1),
    ?assertEqual({alternative, 9443, ?NOW + 1}, C2),
    ?assertEqual(no_alternative, nhttpc_alt_svc:update(none, C2)).

cache_keeps_quic_failed(_Config) ->
    C1 = nhttpc_alt_svc:update(quic_failed, {alternative, 8443, ?NOW}),
    ?assertEqual(quic_failed, C1),
    ?assertEqual(quic_failed, nhttpc_alt_svc:update({h3, 8443, ?NOW}, C1)),
    ?assertEqual(quic_failed, nhttpc_alt_svc:update(none, C1)),
    ?assertEqual(quic_failed, nhttpc_alt_svc:update(quic_failed, no_alternative)).

pick_honours_the_deadline(_Config) ->
    ?assertEqual({quic, 8443}, nhttpc_alt_svc:pick({alternative, 8443, ?NOW + 1}, ?NOW)),
    ?assertEqual(tcp, nhttpc_alt_svc:pick({alternative, 8443, ?NOW}, ?NOW)),
    ?assertEqual(tcp, nhttpc_alt_svc:pick(no_alternative, ?NOW)),
    ?assertEqual(tcp, nhttpc_alt_svc:pick(quic_failed, ?NOW)).

alt_used_names_the_origin_host_and_the_port(_Config) ->
    ?assertEqual(<<"origin.example:443">>, nhttpc_alt_svc:alt_used(<<"origin.example">>, 443)),
    ?assertEqual(<<"127.0.0.1:8443">>, nhttpc_alt_svc:alt_used(<<"127.0.0.1">>, 8443)),
    ?assertEqual(<<"[::1]:8443">>, nhttpc_alt_svc:alt_used(<<"::1">>, 8443)).

%%%-----------------------------------------------------------------------------
%%% PROPERTIES
%%%-----------------------------------------------------------------------------

prop_parse_never_crashes_and_makes_no_atom(_Config) ->
    Prop = ?FORALL(
        Parts,
        list(oneof([byte(), elements(fragments())])),
        begin
            Value = iolist_to_binary(Parts),
            Atoms = erlang:system_info(atom_count),
            Result = nhttpc_alt_svc:parse(Value),
            erlang:system_info(atom_count) =:= Atoms andalso
                case Result of
                    {ok, clear} -> true;
                    {ok, [_ | _]} -> true;
                    {error, invalid} -> true
                end
        end
    ),
    ?assert(triq:check(Prop, 2000)).

prop_rendered_alternatives_round_trip(_Config) ->
    Prop = ?FORALL(
        Alternatives,
        resize(?MAX_ALTERNATIVES, non_empty(list(alternative()))),
        nhttpc_alt_svc:parse(render(Alternatives)) =:= {ok, [Alt || {Alt, _} <- Alternatives]}
    ),
    ?assert(triq:check(Prop, 500)).

%%%-----------------------------------------------------------------------------
%%% HELPERS
%%%-----------------------------------------------------------------------------

alt_svc(Value) ->
    [{<<"alt-svc">>, Value}].

fragments() ->
    [
        <<"h3">>,
        <<"=">>,
        <<"\"">>,
        <<":">>,
        <<"443">>,
        <<";">>,
        <<",">>,
        <<" ">>,
        <<"\t">>,
        <<"\\">>,
        <<"ma=">>,
        <<"clear">>,
        <<"[::1]">>
    ].

alternative() ->
    ?LET(
        {Protocol, Host, Port, Ma, Ows, Unknown},
        {
            elements([<<"h3">>, <<"h2">>, <<"h3-29">>, <<"x%2Cy">>]),
            elements([<<>>, <<"alt.example">>, <<"[::1]">>, <<"10.0.0.1">>]),
            int(1, 65535),
            oneof([default, int(0, 100000)]),
            elements([<<>>, <<" ">>, <<"\t ">>]),
            elements([none, <<"persist=1">>, <<"x=\"a,\\\"b\"">>])
        },
        {
            #{
                protocol => Protocol,
                host => Host,
                port => Port,
                ma =>
                    case Ma of
                        default -> ?DAY;
                        Seconds -> Seconds
                    end
            },
            {Ma, Ows, Unknown}
        }
    ).

render(Alternatives) ->
    iolist_to_binary(lists:join(<<", ">>, [render_one(A) || A <- Alternatives])).

render_one({#{protocol := Protocol, host := Host, port := Port}, {Ma, Ows, Unknown}}) ->
    MaPart =
        case Ma of
            default -> [];
            Seconds -> [Ows, <<";">>, Ows, <<"ma=">>, integer_to_binary(Seconds)]
        end,
    UnknownPart =
        case Unknown of
            none -> [];
            Param -> [Ows, <<";">>, Ows, Param]
        end,
    [Protocol, <<"=\"">>, Host, <<":">>, integer_to_binary(Port), <<"\"">>, MaPart, UnknownPart].
