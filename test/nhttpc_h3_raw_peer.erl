-module(nhttpc_h3_raw_peer).

-moduledoc """
An HTTP/3 peer on a raw nquic listener and the `nhttp_h3` server codec.
It serves one connection at a time and answers each request as its mode
says:

- `hold_response`: a 200 with 4000 octets of body and no FIN. The
  response stays open until the client ends the stream.
- `reserved_uni`: opens a uni stream of the reserved type 0x21, sends
  some octets on it without FIN, and answers 200 when the client stops
  that stream, or after one second.
- `server_bidi`: opens a bidi stream toward the client, sends one octet
  on it, and does not answer.
- `stop_then_respond`: a request whose body is still open gets
  STOP_SENDING(H3_NO_ERROR) and then a complete 200 response.
- `respond_early`: a request whose body is still open gets a complete 200
  response at once, with no STOP_SENDING. The peer keeps reading the body
  and reports its size when FIN arrives.
- `respond_unread`: like `respond_early`, but the peer never reads the
  body, so the stream window of the client stays closed.
- `hold_unread`: the peer reads no octet of the body and does not answer.
- `reset_unread`: a request whose body is still open gets
  RESET_STREAM(H3_INTERNAL_ERROR) on the response, and the peer never
  reads the body.
- `{delay_settings, Ms}`: the peer completes the QUIC handshake, sends its
  SETTINGS `Ms` milliseconds later, and answers each request with a 200.

The peer reports to its owner as `{nhttpc_h3_raw_peer, Peer, Report}`
with `Report` one of `{request, StreamId, Fin}`,
`{stop_sending, StreamId, Code}`, `{stream_reset, StreamId, Code}`,
`{reserved_uni, StreamId}`, `{server_bidi, StreamId}`,
`{body_end, StreamId, Octets}` and `connection_closed`.

`nhttp` stops an unknown uni stream, cannot open a stream of a reserved
type or a bidi stream toward the client, and does not report what the
client sends. This peer can.
""".

%%%-----------------------------------------------------------------------------
%%% EXPORTS
%%%-----------------------------------------------------------------------------
-export([start/3, start/4, stop/1, drain/1]).
-export([init/5]).

-export_type([mode/0]).

%%%-----------------------------------------------------------------------------
%%% TYPES
%%%-----------------------------------------------------------------------------
-type mode() ::
    hold_response
    | reserved_uni
    | server_bidi
    | stop_then_respond
    | respond_early
    | respond_unread
    | hold_unread
    | reset_unread
    | {delay_settings, pos_integer()}.

-record(peer, {
    owner :: pid(),
    mode :: mode(),
    ctx :: nquic:ctx(),
    h3 :: nhttp_h3:conn(),
    pending = #{} :: #{nquic:stream_id() => nquic:stream_id()},
    received = #{} :: #{nquic:stream_id() => non_neg_integer()},
    unread = [] :: [nquic:stream_id()]
}).

%%%-----------------------------------------------------------------------------
%%% MACROS
%%%-----------------------------------------------------------------------------
-define(H3_NO_ERROR, 16#100).
-define(H3_INTERNAL_ERROR, 16#102).
-define(RESERVED_TYPE, 16#21).
-define(HOLD_BODY_SIZE, 4000).
-define(RESERVED_GRACE_MS, 1000).

%%%-----------------------------------------------------------------------------
%%% API
%%%-----------------------------------------------------------------------------
-doc "Start a peer that reports to the caller. Returns its UDP port.".
-spec start(file:filename(), file:filename(), mode()) -> {ok, pid(), inet:port_number()}.
start(CertFile, KeyFile, Mode) ->
    start(CertFile, KeyFile, Mode, #{}).

-doc """
Start a peer whose listener takes `Transport` as the `transport` options
of `nquic:listen/2`, for example a small `initial_max_stream_data_bidi_remote`.
""".
-spec start(file:filename(), file:filename(), mode(), map()) ->
    {ok, pid(), inet:port_number()}.
start(CertFile, KeyFile, Mode, Transport) ->
    proc_lib:start(?MODULE, init, [self(), CertFile, KeyFile, Mode, Transport]).

-doc "Close the current connection of the peer with CONNECTION_CLOSE(NO_ERROR).".
-spec drain(pid()) -> ok.
drain(Peer) ->
    Peer ! {quic_drain, ?MODULE},
    ok.

-doc "Stop the peer and its listener.".
-spec stop(pid()) -> ok.
stop(Peer) ->
    MRef = monitor(process, Peer),
    exit(Peer, kill),
    receive
        {'DOWN', MRef, process, Peer, _} -> ok
    end.

%%%-----------------------------------------------------------------------------
%%% PROCESS
%%%-----------------------------------------------------------------------------
-doc false.
-spec init(pid(), file:filename(), file:filename(), mode(), map()) -> no_return().
init(Owner, CertFile, KeyFile, Mode, Transport) ->
    TlsOpts = #{certfile => CertFile, keyfile => KeyFile, alpn => [<<"h3">>]},
    {ok, Listener} = nquic:listen(0, #{tls => TlsOpts, transport => Transport}),
    {ok, Port} = nquic_listener:get_port(Listener),
    proc_lib:init_ack({ok, self(), Port}),
    accept_loop(Listener, Owner, Mode).

-spec accept_loop(nquic:listener(), pid(), mode()) -> no_return().
accept_loop(Listener, Owner, Mode) ->
    {ok, Ctx0} = nquic:accept(Listener),
    {ok, Ctx1} = nquic_lib:takeover(Ctx0),
    Peer0 = #peer{owner = Owner, mode = Mode, ctx = Ctx1, h3 = nhttp_h3:new(server, #{})},
    Peer1 = open_local_streams_after(Mode, Peer0),
    {ok, Events, Ctx2} = nquic_lib:recv_pending(Peer1#peer.ctx),
    case serve(handle_quic_events(Events, Peer1#peer{ctx = Ctx2})) of
        closed -> accept_loop(Listener, Owner, Mode)
    end.

-spec serve(#peer{} | closed) -> closed.
serve(closed) ->
    closed;
serve(#peer{ctx = Ctx} = Peer) ->
    {ok, Ctx1} = nquic_lib:flush(Ctx),
    Peer1 = Peer#peer{ctx = Ctx1},
    receive
        {packet, Source, Bin} ->
            serve(after_io(nquic_lib:handle_packet(Ctx1, Source, Bin), Peer1));
        {packet, Source, Bin, ECN} ->
            serve(after_io(nquic_lib:handle_packet(Ctx1, Source, Bin, ECN), Peer1));
        {packet_batch, Source, Buf, GsoSize, ECN} ->
            serve(
                after_io(nquic_lib:handle_packet_batch(Ctx1, Source, Buf, GsoSize, ECN), Peer1)
            );
        {quic_timeout, Type} ->
            serve(after_io(nquic_lib:timeout(Ctx1, Type), Peer1));
        {respond, ReservedId} ->
            serve(respond_pending(ReservedId, Peer1));
        open_local_streams ->
            serve(open_local_streams(Peer1));
        {quic_drain, _Listener} ->
            {ok, _} = nquic_lib:close(Ctx1),
            closed
    end.

-spec open_local_streams_after(mode(), #peer{}) -> #peer{}.
open_local_streams_after({delay_settings, DelayMs}, Peer) ->
    _ = erlang:send_after(DelayMs, self(), open_local_streams),
    Peer;
open_local_streams_after(_Mode, Peer) ->
    open_local_streams(Peer).

-spec open_local_streams(#peer{}) -> #peer{}.
open_local_streams(#peer{ctx = Ctx, h3 = H3} = Peer) ->
    {ok, CtrlId, Ctx1} = nquic_lib:open_stream(Ctx, #{type => uni}),
    {ok, EncId, Ctx2} = nquic_lib:open_stream(Ctx1, #{type => uni}),
    {ok, DecId, Ctx3} = nquic_lib:open_stream(Ctx2, #{type => uni}),
    {ok, H3a, Actions} = nhttp_h3:init_local_streams(
        H3, #{control => CtrlId, encoder => EncId, decoder => DecId}
    ),
    execute(Actions, Peer#peer{ctx = Ctx3, h3 = H3a}).

-spec after_io(
    {ok, [nquic_protocol:event()], nquic:ctx()} | {error, term(), nquic:ctx()}, #peer{}
) -> #peer{} | closed.
after_io({ok, Events, Ctx}, Peer) ->
    handle_quic_events(Events, Peer#peer{ctx = Ctx});
after_io({error, _Reason, _Ctx}, Peer) ->
    report(connection_closed, Peer),
    closed.

-spec handle_quic_events([nquic_protocol:event()], #peer{} | closed) -> #peer{} | closed.
handle_quic_events(_Events, closed) ->
    closed;
handle_quic_events([], Peer) ->
    Peer;
handle_quic_events([Event | Rest], Peer) ->
    handle_quic_events(Rest, handle_quic_event(Event, Peer)).

-spec handle_quic_event(nquic_protocol:event(), #peer{}) -> #peer{} | closed.
handle_quic_event({stream_opened, StreamId}, #peer{h3 = H3} = Peer) ->
    {ok, H3a} = nhttp_h3:stream_opened(H3, StreamId, stream_type(StreamId)),
    Peer#peer{h3 = H3a};
handle_quic_event({stream_data, StreamId}, #peer{unread = Unread} = Peer) ->
    case lists:member(StreamId, Unread) of
        true -> Peer;
        false -> read_stream(StreamId, Peer)
    end;
handle_quic_event({stop_sending, StreamId, Code}, Peer) ->
    report({stop_sending, StreamId, Code}, Peer),
    case maps:is_key(StreamId, Peer#peer.pending) of
        true -> respond_pending(StreamId, Peer);
        false -> Peer
    end;
handle_quic_event({stream_reset, StreamId, Code}, #peer{h3 = H3} = Peer) ->
    report({stream_reset, StreamId, Code}, Peer),
    {ok, _Events, H3a} = nhttp_h3:stream_reset(H3, StreamId, Code),
    Peer#peer{h3 = H3a};
handle_quic_event(connection_closed, Peer) ->
    report(connection_closed, Peer),
    closed;
handle_quic_event(_Event, Peer) ->
    Peer.

-spec read_stream(nquic:stream_id(), #peer{}) -> #peer{} | closed.
read_stream(StreamId, #peer{ctx = Ctx, h3 = H3} = Peer) ->
    case nquic_lib:recv(Ctx, StreamId) of
        {ok, Bin, IsFin, Ctx1} ->
            Fin =
                case IsFin of
                    true -> fin;
                    false -> nofin
                end,
            {ok, H3Events, H3a, Actions} = nhttp_h3:recv(H3, StreamId, Bin, Fin),
            Peer1 = execute(Actions, Peer#peer{ctx = Ctx1, h3 = H3a}),
            lists:foldl(fun handle_h3_event/2, Peer1, H3Events);
        {error, no_data} ->
            Peer
    end.

-spec handle_h3_event(nhttp_h3:event(), #peer{} | closed) -> #peer{} | closed.
handle_h3_event(_Event, closed) ->
    closed;
handle_h3_event({request, StreamId, _Request, Fin}, Peer) ->
    report({request, StreamId, Fin}, Peer),
    answer(Peer#peer.mode, StreamId, Fin, Peer);
handle_h3_event({data, StreamId, Bin, Fin}, #peer{received = Received} = Peer) ->
    Octets = maps:get(StreamId, Received, 0) + byte_size(Bin),
    case Fin of
        fin ->
            report({body_end, StreamId, Octets}, Peer),
            Peer#peer{received = maps:remove(StreamId, Received)};
        nofin ->
            Peer#peer{received = Received#{StreamId => Octets}}
    end;
handle_h3_event(_Event, Peer) ->
    Peer.

-spec answer(mode(), nquic:stream_id(), nhttp_h3:fin(), #peer{}) -> #peer{}.
answer(hold_response, StreamId, _Fin, #peer{h3 = H3} = Peer) ->
    {ok, H3a, HdrActions} = nhttp_h3:send_headers(H3, StreamId, status_200(), nofin),
    {ok, H3b, DataActions} = nhttp_h3:send_data(
        H3a, StreamId, binary:copy(<<"h">>, ?HOLD_BODY_SIZE), nofin
    ),
    execute(HdrActions ++ DataActions, Peer#peer{h3 = H3b});
answer(reserved_uni, StreamId, _Fin, #peer{ctx = Ctx, pending = Pending} = Peer) ->
    {ok, UniId, Ctx1} = nquic_lib:open_stream(Ctx, #{type => uni}),
    {ok, Ctx2} = nquic_lib:send(Ctx1, UniId, <<?RESERVED_TYPE, "reserved stream padding">>),
    report({reserved_uni, UniId}, Peer),
    _ = erlang:send_after(?RESERVED_GRACE_MS, self(), {respond, UniId}),
    Peer#peer{ctx = Ctx2, pending = Pending#{UniId => StreamId}};
answer(server_bidi, _StreamId, _Fin, #peer{ctx = Ctx} = Peer) ->
    {ok, BidiId, Ctx1} = nquic_lib:open_stream(Ctx, #{type => bidi}),
    {ok, Ctx2} = nquic_lib:send(Ctx1, BidiId, <<0>>),
    report({server_bidi, BidiId}, Peer),
    Peer#peer{ctx = Ctx2};
answer(stop_then_respond, StreamId, nofin, #peer{ctx = Ctx} = Peer) ->
    {ok, Ctx1} = nquic_lib:stop_sending(Ctx, StreamId, ?H3_NO_ERROR),
    respond(StreamId, <<"stopped">>, Peer#peer{ctx = Ctx1});
answer(stop_then_respond, StreamId, fin, Peer) ->
    respond(StreamId, <<"complete">>, Peer);
answer(respond_early, StreamId, _Fin, Peer) ->
    respond(StreamId, <<"early">>, Peer);
answer(respond_unread, StreamId, _Fin, #peer{unread = Unread} = Peer) ->
    respond(StreamId, <<"early">>, Peer#peer{unread = [StreamId | Unread]});
answer(hold_unread, StreamId, _Fin, #peer{unread = Unread} = Peer) ->
    Peer#peer{unread = [StreamId | Unread]};
answer(reset_unread, StreamId, _Fin, #peer{ctx = Ctx, unread = Unread} = Peer) ->
    {ok, Ctx1} = nquic_lib:reset_stream(Ctx, StreamId, ?H3_INTERNAL_ERROR),
    Peer#peer{ctx = Ctx1, unread = [StreamId | Unread]};
answer({delay_settings, _DelayMs}, StreamId, _Fin, Peer) ->
    respond(StreamId, <<"ok">>, Peer).

-spec respond_pending(nquic:stream_id(), #peer{}) -> #peer{}.
respond_pending(ReservedId, #peer{pending = Pending} = Peer) ->
    case maps:take(ReservedId, Pending) of
        {StreamId, Pending1} -> respond(StreamId, <<"ok">>, Peer#peer{pending = Pending1});
        error -> Peer
    end.

-spec respond(nquic:stream_id(), binary(), #peer{}) -> #peer{}.
respond(StreamId, Body, #peer{h3 = H3} = Peer) ->
    {ok, H3a, Actions} = nhttp_h3:send_response(H3, StreamId, status_200(), Body),
    execute(Actions, Peer#peer{h3 = H3a}).

-spec execute([nhttp_h3:action()], #peer{}) -> #peer{}.
execute([], Peer) ->
    Peer;
execute([{send, StreamId, Data} | Rest], #peer{ctx = Ctx} = Peer) ->
    {ok, Ctx1} = nquic_lib:send(Ctx, StreamId, Data),
    execute(Rest, Peer#peer{ctx = Ctx1});
execute([{send_fin, StreamId, Data} | Rest], #peer{ctx = Ctx} = Peer) ->
    {ok, Ctx1} = nquic_lib:send_fin(Ctx, StreamId, Data),
    execute(Rest, Peer#peer{ctx = Ctx1}).

-spec status_200() -> nhttp_lib:headers().
status_200() ->
    [{<<":status">>, <<"200">>}].

-spec stream_type(nquic:stream_id()) -> bidi | uni.
stream_type(StreamId) when StreamId band 2 =:= 0 -> bidi;
stream_type(_StreamId) -> uni.

-spec report(term(), #peer{}) -> ok.
report(Report, #peer{owner = Owner}) ->
    Owner ! {?MODULE, self(), Report},
    ok.
