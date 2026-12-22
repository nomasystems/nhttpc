-module(nhttpc_alt_svc).

-moduledoc """
HTTP/3 endpoint discovery from the `Alt-Svc` response field (RFC 7838,
RFC 9114 Section 3.1.1). The module is pure.

- `parse/1` reads one field value. It never makes an atom from the value
  and refuses a value above 4096 octets.
- A connection keeps a `t:tracker/0` and gives it the status and the
  headers of each response with `observe/4`. The tracker gives an
  `t:event/0` when the value changes, when half the freshness of the
  last value passed, and for a 421 response on QUIC.
- A pool keeps a `t:cache/0`, moves it with `update/2`, and asks
  `pick/2` how to open its next connection.

An event names only an `h3` alternative on the origin host, on any
port. The first such alternative of the value, in the order of the
value, wins. A value without one gives `none`, as `clear` does. A value
that does not parse gives no event, and the cache stays. An `Alt-Svc`
field in a 421 response is ignored (RFC 7838 Section 6). A 421 on QUIC
gives `quic_failed`.

Freshness is `ma` minus the `Age` of the response, in seconds from
receipt (RFC 7838 Section 3.1). `ma` defaults to 86400. The first `ma`
of an alternative wins, and an `ma` that is not `delta-seconds` is
ignored. `persist` and unknown parameters are ignored.
""".

-export([
    alt_used/2,
    observe/4,
    parse/1,
    pick/2,
    tracker/2,
    update/2
]).

-export_type([
    alternative/0,
    cache/0,
    event/0,
    tracker/0,
    value/0
]).

-type alternative() :: #{
    protocol := binary(),
    host := binary(),
    port := inet:port_number(),
    ma := non_neg_integer()
}.
-type value() :: clear | [alternative(), ...].
-type event() :: none | {h3, inet:port_number(), Deadline :: integer()} | quic_failed.
-type cache() ::
    no_alternative
    | {alternative, inet:port_number(), Deadline :: integer()}
    | quic_failed.

-define(MAX_VALUE_SIZE, 4096).
-define(DEFAULT_MA, 86400).
-define(MAX_DELTA_SECONDS, 2147483648).
-define(MAX_PORT_DIGITS, 5).
-define(MAX_PORT, 65535).
-define(MS_PER_SECOND, 1000).
-define(MISDIRECTED_REQUEST, 421).

-record(tracker, {
    host :: binary(),
    transport :: tcp | quic,
    last = none :: binary() | none,
    refresh_at = infinity :: integer() | infinity
}).

-opaque tracker() :: #tracker{}.

-doc """
The value of the `Alt-Used` request field for an alternative on the
origin host `Host` and the port `Port` (RFC 7838 Section 5). An IPv6
literal gets its brackets.
""".
-spec alt_used(binary(), inet:port_number()) -> binary().
alt_used(Host, Port) ->
    PortBin = integer_to_binary(Port),
    case binary:match(Host, <<":">>) of
        nomatch -> <<Host/binary, ":", PortBin/binary>>;
        _ -> <<"[", Host/binary, "]:", PortBin/binary>>
    end.

-doc """
Read the `Alt-Svc` field of one response. `Now` is
`erlang:monotonic_time(millisecond)`, and the deadline of an event is on
the same clock. The lines of a repeated field are joined with commas
(RFC 9110 Section 5.3). A response without the field gives no event.
""".
-spec observe(nhttp_lib:status(), nhttp_lib:headers(), integer(), tracker()) ->
    {report, event(), tracker()} | {quiet, tracker()}.
observe(?MISDIRECTED_REQUEST, _Headers, _Now, #tracker{transport = quic} = Tracker) ->
    {report, quic_failed, Tracker};
observe(?MISDIRECTED_REQUEST, _Headers, _Now, #tracker{transport = tcp} = Tracker) ->
    {quiet, Tracker};
observe(_Status, Headers, Now, Tracker) ->
    case field_value(Headers) of
        none -> {quiet, Tracker};
        Value -> seen(Value, Headers, Now, Tracker)
    end.

-doc """
Parse one `Alt-Svc` field value (RFC 7838 Section 3). A value that holds
`clear` among other elements is `clear`. Empty list elements are
skipped. Protocol identifiers stay as received.
""".
-spec parse(binary()) -> {ok, value()} | {error, invalid}.
parse(Value) when byte_size(Value) > ?MAX_VALUE_SIZE ->
    {error, invalid};
parse(Value) ->
    case elements(Value, false, []) of
        {ok, true, _Alternatives} -> {ok, clear};
        {ok, false, [_ | _] = Alternatives} -> {ok, lists:reverse(Alternatives)};
        {ok, false, []} -> {error, invalid};
        error -> {error, invalid}
    end.

-doc """
How a pool opens its next connection: over QUIC to the port of a fresh
alternative, or over TCP.
""".
-spec pick(cache(), integer()) -> {quic, inet:port_number()} | tcp.
pick({alternative, Port, Deadline}, Now) when Deadline > Now -> {quic, Port};
pick({alternative, _Port, _Deadline}, _Now) -> tcp;
pick(no_alternative, _Now) -> tcp;
pick(quic_failed, _Now) -> tcp.

-doc """
A tracker for a connection to the origin host `Host`. `quic` marks a
connection to the alternative, where a 421 response gives `quic_failed`.
""".
-spec tracker(binary(), tcp | quic) -> tracker().
tracker(Host, Transport) ->
    #tracker{host = string:lowercase(Host), transport = Transport}.

-doc """
The cache after an event. A new event replaces the alternative
(RFC 7838 Section 3.1). `quic_failed` holds for the life of the cache.
""".
-spec update(event(), cache()) -> cache().
update(_Event, quic_failed) -> quic_failed;
update(quic_failed, _Cache) -> quic_failed;
update(none, _Cache) -> no_alternative;
update({h3, Port, Deadline}, _Cache) -> {alternative, Port, Deadline}.

-spec after_element(binary(), boolean(), [alternative()]) ->
    {ok, boolean(), [alternative()]} | error.
after_element(Bin, Clear, Acc) ->
    case skip_ows(Bin) of
        <<>> -> {ok, Clear, Acc};
        <<$,, Rest/binary>> -> elements(Rest, Clear, Acc);
        _ -> error
    end.

-spec age(nhttp_lib:headers()) -> non_neg_integer().
age(Headers) ->
    case delta_seconds(nhttp_headers:get(<<"age">>, Headers, <<>>)) of
        {ok, Seconds} -> Seconds;
        error -> 0
    end.

-spec alternative(binary(), binary(), boolean(), [alternative()]) ->
    {ok, boolean(), [alternative()]} | error.
alternative(Protocol, Bin, Clear, Acc) ->
    maybe
        {ok, Authority, Rest} ?= quoted_string(Bin),
        {ok, Host, Port} ?= authority(Authority),
        {ok, Ma, Rest1} ?= parameters(Rest, undefined),
        Alternative = #{protocol => Protocol, host => Host, port => Port, ma => Ma},
        after_element(Rest1, Clear, [Alternative | Acc])
    end.

-spec authority(binary()) -> {ok, binary(), inet:port_number()} | error.
authority(Authority) ->
    case binary:matches(Authority, <<":">>) of
        [] ->
            error;
        Matches ->
            {Colon, 1} = lists:last(Matches),
            <<Host:Colon/binary, ":", PortBin/binary>> = Authority,
            port(Host, PortBin)
    end.

-spec delta_seconds(binary()) -> {ok, non_neg_integer()} | error.
delta_seconds(<<>>) ->
    error;
delta_seconds(Bin) ->
    case is_digits(Bin) of
        true -> {ok, min(binary_to_integer(Bin), ?MAX_DELTA_SECONDS)};
        false -> error
    end.

-spec elements(binary(), boolean(), [alternative()]) -> {ok, boolean(), [alternative()]} | error.
elements(<<C, Rest/binary>>, Clear, Acc) when C =:= $\s; C =:= $\t; C =:= $, ->
    elements(Rest, Clear, Acc);
elements(<<>>, Clear, Acc) ->
    {ok, Clear, Acc};
elements(Bin, Clear, Acc) ->
    case token(Bin) of
        {<<>>, _Rest} -> error;
        {Protocol, <<$=, Rest/binary>>} -> alternative(Protocol, Rest, Clear, Acc);
        {<<"clear">>, Rest} -> after_element(Rest, true, Acc);
        {_Token, _Rest} -> error
    end.

-spec event(value(), non_neg_integer(), integer(), binary()) ->
    none | {h3, inet:port_number(), integer()}.
event(clear, _Age, _Now, _Host) ->
    none;
event([#{protocol := <<"h3">>, host := AltHost, port := Port, ma := Ma} | Rest], Age, Now, Host) ->
    case Ma > Age andalso same_host(AltHost, Host) of
        true -> {h3, Port, Now + (Ma - Age) * ?MS_PER_SECOND};
        false -> event(Rest, Age, Now, Host)
    end;
event([_Other | Rest], Age, Now, Host) ->
    event(Rest, Age, Now, Host);
event([], _Age, _Now, _Host) ->
    none.

-spec field_value(nhttp_lib:headers()) -> binary() | none.
field_value(Headers) ->
    case [V || {N, V} <- Headers, nhttp_headers:name_eq(N, <<"alt-svc">>)] of
        [] -> none;
        [Value] -> Value;
        Lines -> iolist_to_binary(lists:join(<<", ">>, Lines))
    end.

-spec is_digits(binary()) -> boolean().
is_digits(<<C, Rest/binary>>) when C >= $0, C =< $9 -> is_digits(Rest);
is_digits(<<>>) -> true;
is_digits(_Bin) -> false.

-spec is_qdtext(byte()) -> boolean().
is_qdtext($\t) -> true;
is_qdtext($\s) -> true;
is_qdtext($!) -> true;
is_qdtext(C) when C >= 16#23, C =< 16#5B -> true;
is_qdtext(C) when C >= 16#5D, C =< 16#7E -> true;
is_qdtext(C) when C >= 16#80 -> true;
is_qdtext(_C) -> false.

-spec is_quotable(byte()) -> boolean().
is_quotable($\t) -> true;
is_quotable(C) when C >= 16#20, C =< 16#7E -> true;
is_quotable(C) when C >= 16#80 -> true;
is_quotable(_C) -> false.

-spec parameter_value(binary()) -> {ok, binary(), binary()} | error.
parameter_value(<<$", _/binary>> = Bin) ->
    quoted_string(Bin);
parameter_value(Bin) ->
    case token(Bin) of
        {<<>>, _Rest} -> error;
        {Value, Rest} -> {ok, Value, Rest}
    end.

-spec parameters(binary(), non_neg_integer() | undefined) ->
    {ok, non_neg_integer(), binary()} | error.
parameters(Bin, Ma) ->
    case skip_ows(Bin) of
        <<$;, Rest/binary>> ->
            maybe
                {Name, <<$=, Rest1/binary>>} ?= token(skip_ows(Rest)),
                true ?= Name =/= <<>>,
                {ok, Value, Rest2} ?= parameter_value(Rest1),
                parameters(Rest2, take_ma(Name, Value, Ma))
            else
                _ -> error
            end;
        Rest ->
            {ok, with_default_ma(Ma), Rest}
    end.

-spec port(binary(), binary()) -> {ok, binary(), inet:port_number()} | error.
port(Host, PortBin) when
    byte_size(PortBin) > 0, byte_size(PortBin) =< ?MAX_PORT_DIGITS
->
    case is_digits(PortBin) andalso binary_to_integer(PortBin) of
        Port when is_integer(Port), Port > 0, Port =< ?MAX_PORT -> {ok, Host, Port};
        _ -> error
    end;
port(_Host, _PortBin) ->
    error.

-spec quoted_string(binary()) -> {ok, binary(), binary()} | error.
quoted_string(<<$", Rest/binary>>) ->
    quoted_string(Rest, []);
quoted_string(_Bin) ->
    error.

-spec quoted_string(binary(), [byte()]) -> {ok, binary(), binary()} | error.
quoted_string(<<$", Rest/binary>>, Acc) ->
    {ok, list_to_binary(lists:reverse(Acc)), Rest};
quoted_string(<<$\\, C, Rest/binary>>, Acc) ->
    case is_quotable(C) of
        true -> quoted_string(Rest, [C | Acc]);
        false -> error
    end;
quoted_string(<<C, Rest/binary>>, Acc) ->
    case is_qdtext(C) of
        true -> quoted_string(Rest, [C | Acc]);
        false -> error
    end;
quoted_string(<<>>, _Acc) ->
    error.

-spec refresh_at(none | {h3, inet:port_number(), integer()}, integer()) -> integer() | infinity.
refresh_at({h3, _Port, Deadline}, Now) -> Now + (Deadline - Now) div 2;
refresh_at(none, _Now) -> infinity.

-spec same_host(binary(), binary()) -> boolean().
same_host(<<>>, _Host) ->
    true;
same_host(AltHost, Host) ->
    string:lowercase(strip_brackets(AltHost)) =:= Host.

-spec seen(binary(), nhttp_lib:headers(), integer(), tracker()) ->
    {report, event(), tracker()} | {quiet, tracker()}.
seen(Value, _Headers, Now, #tracker{last = Value, refresh_at = RefreshAt} = Tracker) when
    Now < RefreshAt
->
    {quiet, Tracker};
seen(Value, Headers, Now, #tracker{host = Host} = Tracker) ->
    Last = binary:copy(Value),
    case parse(Value) of
        {ok, Parsed} ->
            Event = event(Parsed, age(Headers), Now, Host),
            {report, Event, Tracker#tracker{last = Last, refresh_at = refresh_at(Event, Now)}};
        {error, invalid} ->
            {quiet, Tracker#tracker{last = Last, refresh_at = infinity}}
    end.

-spec skip_ows(binary()) -> binary().
skip_ows(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t -> skip_ows(Rest);
skip_ows(Bin) -> Bin.

-spec strip_brackets(binary()) -> binary().
strip_brackets(<<$[, Rest/binary>>) when byte_size(Rest) > 0 ->
    case binary:last(Rest) of
        $] -> binary:part(Rest, 0, byte_size(Rest) - 1);
        _ -> Rest
    end;
strip_brackets(Host) ->
    Host.

-spec take_ma(binary(), binary(), non_neg_integer() | undefined) ->
    non_neg_integer() | undefined.
take_ma(Name, Value, undefined) ->
    case nhttp_headers:name_eq(Name, <<"ma">>) andalso delta_seconds(Value) of
        {ok, Seconds} -> Seconds;
        _ -> undefined
    end;
take_ma(_Name, _Value, Ma) ->
    Ma.

-spec token(binary()) -> {binary(), binary()}.
token(Bin) ->
    token(Bin, 0).

-spec token(binary(), non_neg_integer()) -> {binary(), binary()}.
token(Bin, N) when N < byte_size(Bin) ->
    case nhttp_headers:is_tchar(binary:at(Bin, N)) of
        true -> token(Bin, N + 1);
        false -> split_binary(Bin, N)
    end;
token(Bin, N) ->
    split_binary(Bin, N).

-spec with_default_ma(non_neg_integer() | undefined) -> non_neg_integer().
with_default_ma(undefined) -> ?DEFAULT_MA;
with_default_ma(Ma) -> Ma.
