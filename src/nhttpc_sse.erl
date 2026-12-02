-module(nhttpc_sse).

-moduledoc """
Decoder for `text/event-stream` response bodies (server-sent events).

The WHATWG HTML Living Standard defines the format, in the section
"Server-sent events". The decoder is pure. The caller gives it each
chunk of the response body, in order, and gets the complete items of
that chunk.

- `{event, #{type, data, id}}` for each event. `type` is `<<"message">>`
  when the stream gives no event type. `id` is the last event ID when
  the event ends.
- `{retry, Ms}` for each `retry` field with a value of ASCII digits.

The decoder does not reconnect. After the stream ends, `last_event_id/1`
gives the value for the `last-event-id` header of the next request.
Fields are binaries as received. The decoder does not check UTF-8. An
event that is not complete when the stream ends is not given.

## Recipe

```erlang
{ok, Req0} = nhttpc:url(get, <<"https://example.com/events">>),
Req = Req0#{headers => [{<<"accept">>, <<"text/event-stream">>},
                        {<<"accept-encoding">>, <<"identity">>}]},
{ok, H} = nhttpc:stream(Req, #{max_response_size => infinity,
                               timeouts => #{request => 60_000}}),
receive
    {nhttpc, H, {headers, 200, Headers}} ->
        case nhttpc_sse:is_event_stream(Headers) of
            true -> loop(H, nhttpc_sse:new());
            false -> ok = nhttpc:cancel(H), {error, not_an_event_stream}
        end;
    {nhttpc, H, {headers, Status, _}} ->
        ok = nhttpc:cancel(H),
        {error, {status, Status}};
    {nhttpc, H, {error, Reason}} ->
        {error, Reason}
end.

loop(H, D0) ->
    receive
        {nhttpc, H, {data, <<>>, _}} -> loop(H, D0);
        {nhttpc, H, {data, Chunk, _}} ->
            case nhttpc_sse:decode(Chunk, D0) of
                {ok, Items, D} ->
                    ok = handle(Items),
                    ok = nhttpc:consume(H, byte_size(Chunk)),
                    loop(H, D);
                {error, Reason} ->
                    ok = nhttpc:cancel(H),
                    {error, Reason, nhttpc_sse:last_event_id(D0)}
            end;
        {nhttpc, H, {pause, _}} -> loop(H, D0);
        {nhttpc, H, {resume, _}} -> loop(H, D0);
        {nhttpc, H, {done, _}} -> {closed, nhttpc_sse:last_event_id(D0)};
        {nhttpc, H, {error, Reason}} -> {error, Reason, nhttpc_sse:last_event_id(D0)}
    end.
```

`consume/2` after each chunk is required on every path. Without it, the
stream stops after the credit of `consume_initial`. On a shared
connection the peer stops after 65535 octets plus `consume_initial`.
An HTTP/2 stream can end with an empty `data` event. `consume/2` takes a
positive count, so the loop skips that event.

`accept-encoding: identity` keeps the body uncompressed. A `oneshot`
stream asks for gzip and deflate by default, and a shared connection
does not decompress.

The timeouts depend on the path:

- `oneshot` on HTTP/1.1 and HTTP/2: `timeouts.request` bounds each
  socket read, with a default of 30000 ms. The server must send an
  event or a comment more often than that. `max_response_size` bounds
  the whole body, with a default of 100 MiB. Set it to `infinity` for a
  stream that does not end.
- `via => {pool, _}` and `via => {conn, _}` on HTTP/2:
  `timeouts.request` bounds the whole stream. Set it to `infinity` for a
  stream that does not end.
- `oneshot` on HTTP/3 gives the body only when the response ends. An
  event stream that does not end gives no event on that path.

## Size bound

`max_event_size` bounds the octets that the decoder holds for one
event: the data buffer, with one LF for each `data` line, plus the
octets of a line that is not complete. The default is 1048576 octets.
Above the bound, `decode/2` returns
`{error, {sse_error, {event_too_large, Max}}}`.
The bound also stops a line that has no end.
""".

%%%-----------------------------------------------------------------------------
%% EXPORTS - API
%%%-----------------------------------------------------------------------------
-export([
    decode/2,
    is_event_stream/1,
    last_event_id/1,
    new/0,
    new/1
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([
    decoder/0,
    event/0,
    item/0,
    opts/0
]).

-type event() :: #{type := binary(), data := binary(), id := binary()}.

-type item() :: {event, event()} | {retry, non_neg_integer()}.

-type opts() :: #{max_event_size => pos_integer()}.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(DEFAULT_MAX_EVENT_SIZE, 1048576).

-record(decoder, {
    stage = bom :: bom | lines,
    pending = <<>> :: binary(),
    skip_lf = false :: boolean(),
    type = <<>> :: binary(),
    data = [] :: [binary() | $\n],
    data_size = 0 :: non_neg_integer(),
    id = <<>> :: binary(),
    last_id = <<>> :: binary(),
    max :: pos_integer(),
    line_end :: binary:cp()
}).

-opaque decoder() :: #decoder{}.

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-doc """
Decode the next chunk of the body.

Gives the items that the chunk completes, in stream order, and the
decoder for the next chunk. A chunk can end at any octet, also inside a
CRLF or inside the byte order mark.
""".
-spec decode(binary(), decoder()) -> {ok, [item()], decoder()} | {error, nhttpc:error()}.
decode(Chunk, #decoder{stage = lines, line_end = Cp} = D) ->
    lines(Chunk, D, Cp, []);
decode(Chunk, #decoder{stage = bom, pending = Held, line_end = Cp} = D) ->
    case strip_bom(<<Held/binary, Chunk/binary>>) of
        {held, Prefix} ->
            {ok, [], D#decoder{pending = Prefix}};
        {lines, Bin} ->
            lines(Bin, D#decoder{stage = lines, pending = <<>>}, Cp, [])
    end.

-doc """
`true` when the `content-type` field of `Headers` is `text/event-stream`,
with any parameters.
""".
-spec is_event_stream(nhttp_lib:headers()) -> boolean().
is_event_stream(Headers) ->
    case nhttp_media_type:content_type(Headers) of
        {ok, #{type := <<"text">>, subtype := <<"event-stream">>}} -> true;
        {ok, #{type := _, subtype := _}} -> false;
        {error, missing_content_type} -> false;
        {error, invalid_content_type} -> false
    end.

-doc """
The last event ID: the value of the last `id` field before the last
blank line. Send it as `last-event-id` when the client opens the stream
again. An `id` field after the last blank line does not count.
""".
-spec last_event_id(decoder()) -> binary().
last_event_id(#decoder{last_id = Id}) ->
    Id.

-doc "Make a decoder with the default options.".
-spec new() -> decoder().
new() ->
    new(#{}).

-doc "Make a decoder. `max_event_size` defaults to 1048576 octets.".
-spec new(opts()) -> decoder().
new(#{max_event_size := Max}) when is_integer(Max), Max > 0 ->
    #decoder{max = Max, line_end = line_end_pattern()};
new(Opts) when map_size(Opts) =:= 0 ->
    #decoder{max = ?DEFAULT_MAX_EVENT_SIZE, line_end = line_end_pattern()}.

%%%-----------------------------------------------------------------------------
%% INTERNAL
%%%-----------------------------------------------------------------------------
-spec after_line_end($\r | $\n, binary()) -> {binary(), boolean()}.
after_line_end($\n, Rest) -> {Rest, false};
after_line_end($\r, <<$\n, Rest/binary>>) -> {Rest, false};
after_line_end($\r, <<>>) -> {<<>>, true};
after_line_end($\r, Rest) -> {Rest, false}.

-spec all_digits(binary()) -> boolean().
all_digits(<<C, Rest/binary>>) when C >= $0, C =< $9 -> all_digits(Rest);
all_digits(<<>>) -> true;
all_digits(<<_, _/binary>>) -> false.

-spec append_data(binary(), [binary() | $\n]) -> [binary() | $\n].
append_data(Value, []) -> [Value];
append_data(Value, Data) -> [Value, $\n | Data].

-spec dispatch(decoder(), [item()]) -> {ok, decoder(), [item()]}.
dispatch(#decoder{data = [], id = Id} = D, Acc) ->
    {ok, D#decoder{type = <<>>, last_id = Id}, Acc};
dispatch(#decoder{type = Type, data = Data, id = Id} = D, Acc) ->
    Event = #{
        type => event_type(Type),
        data => iolist_to_binary(lists:reverse(Data)),
        id => Id
    },
    {ok, D#decoder{type = <<>>, data = [], data_size = 0, last_id = Id}, [{event, Event} | Acc]}.

-spec drop_space(binary()) -> binary().
drop_space(<<$\s, Value/binary>>) -> Value;
drop_space(Value) -> Value.

-spec event_type(binary()) -> binary().
event_type(<<>>) -> <<"message">>;
event_type(Type) -> Type.

-spec field(data | event | id | retry, binary(), decoder(), [item()]) ->
    {ok, decoder(), [item()]} | {error, nhttpc:error()}.
field(data, Value, #decoder{data = Data, data_size = Size, max = Max} = D, Acc) ->
    NewSize = Size + byte_size(Value) + 1,
    case NewSize > Max of
        true -> nhttpc_error:sse_error({event_too_large, Max});
        false -> {ok, D#decoder{data = append_data(Value, Data), data_size = NewSize}, Acc}
    end;
field(event, Value, D, Acc) ->
    {ok, D#decoder{type = binary:copy(Value)}, Acc};
field(id, Value, D, Acc) ->
    case binary:match(Value, <<0>>) of
        nomatch -> {ok, D#decoder{id = binary:copy(Value)}, Acc};
        {_, 1} -> {ok, D, Acc}
    end;
field(retry, Value, D, Acc) ->
    case is_digits(Value) of
        true -> {ok, D, [{retry, binary_to_integer(Value)} | Acc]};
        false -> {ok, D, Acc}
    end.

-spec hold(binary(), decoder(), [item()]) -> {ok, [item()], decoder()} | {error, nhttpc:error()}.
hold(Bin, #decoder{pending = Pending, data_size = DataSize, max = Max} = D, Acc) ->
    Held = <<Pending/binary, Bin/binary>>,
    case byte_size(Held) + DataSize > Max of
        true -> nhttpc_error:sse_error({event_too_large, Max});
        false -> {ok, lists:reverse(Acc), D#decoder{pending = Held}}
    end.

-spec is_digits(binary()) -> boolean().
is_digits(<<>>) -> false;
is_digits(Value) -> all_digits(Value).

-spec join(binary(), binary()) -> binary().
join(<<>>, Part) -> Part;
join(Pending, Part) -> <<Pending/binary, Part/binary>>.

-spec line(binary(), decoder(), [item()]) -> {ok, decoder(), [item()]} | {error, nhttpc:error()}.
line(<<>>, D, Acc) -> dispatch(D, Acc);
line(<<"data:", Value/binary>>, D, Acc) -> field(data, drop_space(Value), D, Acc);
line(<<"data">>, D, Acc) -> field(data, <<>>, D, Acc);
line(<<"event:", Value/binary>>, D, Acc) -> field(event, drop_space(Value), D, Acc);
line(<<"event">>, D, Acc) -> field(event, <<>>, D, Acc);
line(<<"id:", Value/binary>>, D, Acc) -> field(id, drop_space(Value), D, Acc);
line(<<"id">>, D, Acc) -> field(id, <<>>, D, Acc);
line(<<"retry:", Value/binary>>, D, Acc) -> field(retry, drop_space(Value), D, Acc);
line(<<"retry">>, D, Acc) -> field(retry, <<>>, D, Acc);
line(<<_, _/binary>>, D, Acc) -> {ok, D, Acc}.

-spec line_end_pattern() -> binary:cp().
line_end_pattern() ->
    binary:compile_pattern([<<"\r">>, <<"\n">>]).

-spec lines(binary(), decoder(), binary:cp(), [item()]) ->
    {ok, [item()], decoder()} | {error, nhttpc:error()}.
lines(<<$\n, Rest/binary>>, #decoder{skip_lf = true} = D, Pattern, Acc) ->
    lines(Rest, D#decoder{skip_lf = false}, Pattern, Acc);
lines(<<>>, D, _Pattern, Acc) ->
    {ok, lists:reverse(Acc), D};
lines(Bin, D, Pattern, Acc) ->
    case binary:match(Bin, Pattern) of
        nomatch ->
            hold(Bin, D#decoder{skip_lf = false}, Acc);
        {Pos, 1} ->
            <<Part:Pos/binary, End, Rest0/binary>> = Bin,
            #decoder{pending = Pending} = D,
            Line = join(Pending, Part),
            {Rest, SkipLf} = after_line_end(End, Rest0),
            case line(Line, D#decoder{pending = <<>>, skip_lf = SkipLf}, Acc) of
                {ok, D1, Acc1} -> lines(Rest, D1, Pattern, Acc1);
                {error, _} = Error -> Error
            end
    end.

-spec strip_bom(binary()) -> {held, binary()} | {lines, binary()}.
strip_bom(<<16#EF, 16#BB, 16#BF, Rest/binary>>) -> {lines, Rest};
strip_bom(<<16#EF, 16#BB>> = Prefix) -> {held, Prefix};
strip_bom(<<16#EF>> = Prefix) -> {held, Prefix};
strip_bom(<<>>) -> {held, <<>>};
strip_bom(Bin) -> {lines, Bin}.
