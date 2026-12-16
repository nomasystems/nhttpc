-module(nhttpc_form_handler).

-moduledoc """
Request handler of `nhttpc_multipart_SUITE`. It takes the octet
count and the digest of a body, and keeps 65536 octets of it at most.

The answer to a complete body has the number of octets in `x-received`, the
MD5 digest in `x-digest`, and the `content-length` and `content-type` of the
request in `x-request-length` and `x-request-type`. Its body is the request
body when that is within the limit, and empty when it is not. `/redirect` answers 307 to `/form`.

A request with an `x-observer` field, the text of a pid, sends
`{form, Pid, started}` to that process, then `{form, Pid, {complete, Octets}}`
when the body is complete, or `{form, Pid, aborted}` when the body ends before
that. `Pid` is the stream process or the connection process. A connection that
ends can stop both with no `aborted`.
""".

-behaviour(nhttp_handler).

%%%-----------------------------------------------------------------------------
%%% EXPORTS
%%%-----------------------------------------------------------------------------
-export([
    handle_request/2,
    handle_request_body/3,
    init/1
]).

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(KEEP_LIMIT, 65536).

-record(body, {
    path :: binary(),
    headers :: nhttp_lib:headers(),
    octets = 0 :: non_neg_integer(),
    digest :: crypto:hash_state(),
    kept = [] :: iodata()
}).

%%%-----------------------------------------------------------------------------
%%% HANDLER CALLBACKS
%%%-----------------------------------------------------------------------------
-spec init(term()) -> {ok, #{}}.
init(_Args) ->
    {ok, #{}}.

-spec handle_request(nhttp_lib:request(), State) -> nhttp_handler:request_result(State) when
    State :: #{}.
handle_request(#{path := Path, headers := Headers, body := Body}, State) ->
    ok = notify(Headers, started),
    New = #body{path = Path, headers = Headers, digest = crypto:hash_init(md5)},
    case Body of
        streaming -> {accept_body, New, State};
        Octets -> {reply, answer(add(iolist_to_binary(Octets), New)), State}
    end.

-spec handle_request_body(nhttp_handler:body_event(), #body{}, State) ->
    nhttp_handler:request_result(State)
when
    State :: #{}.
handle_request_body({data, Chunk}, Body, State) ->
    {accept_body, add(Chunk, Body), State};
handle_request_body({fin, _Trailers}, Body, State) ->
    {reply, answer(Body), State};
handle_request_body({abort, Reason}, #body{headers = Headers}, State) ->
    ok = notify(Headers, aborted),
    {abort, Reason, State}.

%%%-----------------------------------------------------------------------------
%%% INTERNAL
%%%-----------------------------------------------------------------------------
-spec add(binary(), #body{}) -> #body{}.
add(Chunk, #body{octets = Octets, digest = Digest, kept = Kept} = Body) ->
    Total = Octets + byte_size(Chunk),
    Body#body{
        octets = Total,
        digest = crypto:hash_update(Digest, Chunk),
        kept =
            case Total =< ?KEEP_LIMIT of
                true -> [Kept, Chunk];
                false -> []
            end
    }.

-spec answer(#body{}) -> nhttp_lib:response().
answer(#body{headers = Headers, octets = Octets, path = <<"/redirect">>}) ->
    ok = notify(Headers, {complete, Octets}),
    #{status => 307, headers => [{<<"location">>, <<"/form">>}], body => <<>>};
answer(#body{headers = Headers, octets = Octets, digest = Digest, kept = Kept}) ->
    ok = notify(Headers, {complete, Octets}),
    #{
        status => 200,
        headers => [
            {<<"x-received">>, integer_to_binary(Octets)},
            {<<"x-digest">>, binary:encode_hex(crypto:hash_final(Digest))},
            {<<"x-request-length">>, nhttp_headers:get(<<"content-length">>, Headers, <<"none">>)},
            {<<"x-request-type">>, nhttp_headers:get(<<"content-type">>, Headers, <<"none">>)}
        ],
        body => iolist_to_binary(Kept)
    }.

-spec notify(nhttp_lib:headers(), started | aborted | {complete, non_neg_integer()}) -> ok.
notify(Headers, Event) ->
    case nhttp_headers:get(<<"x-observer">>, Headers, none) of
        none ->
            ok;
        Observer ->
            list_to_pid(binary_to_list(Observer)) ! {form, self(), Event},
            ok
    end.
