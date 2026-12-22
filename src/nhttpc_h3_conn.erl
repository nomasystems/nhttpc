-module(nhttpc_h3_conn).

-moduledoc """
HTTP/3 client connection process (proc_lib, library mode).

Manages a single persistent QUIC connection using nquic library mode.
The connection process owns the QUIC context directly, eliminating
the gen_statem overhead of the default nquic API.

Performance characteristics:
- Zero gen_statem dispatch overhead (library mode)
- Connected UDP socket for kernel-routed recv
- Opportunistic request batching via mailbox drain
- Single timer-scheduling flush per batch
- Socket select-based async recv (completion I/O)

## Request body from a source

A send whose stream options carry `collect` and `upload` comes from
`nhttpc:request/2` with a `{stream, Source}` body. It runs in the stream
mode of `nhttpc_conn:open_stream/4`: the process answers
`nhttpc_stream_opened`, sends each part of the response to the owner as
`{nhttpc, Handle, Event}`, and `nhttpc_stream_guard` covers an exit of
this process. Every other stream mode is refused.

The process asks the upload process (`nhttpc_upload`) for one piece of
16384 octets at most when QUIC took every octet of the stream, so the
stream window of the peer stops the source. A response that ends before
the body does not stop the source (RFC 9114 Section 4.1.2). The source
stops at its end, at STOP_SENDING, at the request deadline, at a cancel
and at the exit of the owner, which this process monitors.
""".

-include("nhttpc.hrl").

-compile(
    {inline, [
        has_pending_requests/1,
        find_request_by_stream/2,
        touch_activity/1,
        drain_sends/2,
        bool_to_fin/1
    ]}
).

%%%-----------------------------------------------------------------------------
%% EXPORTS - API
%%%-----------------------------------------------------------------------------
-export([
    cancel/2,
    info/2,
    ping/2,
    retire/1,
    send_async/3,
    send_async/4,
    start_link/1,
    stop/1,
    wait_ready/2
]).

%%%-----------------------------------------------------------------------------
%% EXPORTS - PROC_LIB/SYS CALLBACKS
%%%-----------------------------------------------------------------------------
-export([
    format_status/1,
    init/1,
    system_code_change/4,
    system_continue/3,
    system_get_state/1,
    system_terminate/4
]).

%%%-----------------------------------------------------------------------------
%% TYPES
%%%-----------------------------------------------------------------------------
-export_type([conn_opts/0]).
-type conn_opts() :: #{
    pool_mgr => pid(),
    host := binary() | string() | inet:ip_address(),
    port := inet:port_number(),
    protocols => [nhttp_lib:version()],
    connect_timeout => timeout(),
    request_timeout => timeout(),
    idle_timeout => timeout(),
    otel => boolean() | #{traces => boolean(), metrics => boolean()},
    conn_ets => ets:tid(),
    stream_slots => nhttpc_stream_slots:slots(),
    verify => verify_none | verify_peer,
    cacerts => [public_key:der_encoded()],
    cacertfile => file:filename(),
    alt_svc => boolean(),
    connect_port => inet:port_number()
}.

-type send_item() :: {reference(), nhttp_lib:request(), pid(), nhttpc_conn:send_opts()}.

%%%-----------------------------------------------------------------------------
%% MACROS
%%%-----------------------------------------------------------------------------
-define(MAX_H3_BATCH, 64).
-define(REQUEST_TIMEOUT_CHECK_INTERVAL, 100).
-define(MAX_HANDSHAKE_DRAIN_PACKETS, 256).
-define(DEFAULT_SETTINGS_WAIT_MS, 5000).
-define(GRO_ACTIVATION_BYTES, 600).
-define(QPACK_MAX_TABLE_CAPACITY, 4096).
-define(QPACK_BLOCKED_STREAMS, 16).
-define(UPLOAD_PIECE, 16384).

-record(request_st, {
    stream_ref :: reference(),
    caller_pid :: pid(),
    request :: nhttp_lib:request(),
    deadline :: integer() | infinity | undefined,
    stream_id :: nhttp_lib:stream_id() | undefined,
    response :: nhttp_lib:response() | undefined,
    body_acc = [] :: [binary()],
    body_size = 0 :: non_neg_integer(),
    max_response_size = ?DEFAULT_MAX_RESPONSE_SIZE :: pos_integer() | infinity,
    max_header_size = ?DEFAULT_MAX_HEADER_SIZE :: pos_integer() | infinity,
    max_headers_count = ?DEFAULT_MAX_HEADERS_COUNT :: pos_integer() | infinity,
    stream_mode = false :: boolean()
}).

-record(upload, {
    feeder :: pid(),
    mref :: reference(),
    demanded = false :: boolean()
}).

-record(held, {
    frames = [] :: [{iodata(), nhttp_h3:fin()}],
    body = none :: none | binary(),
    deadline = infinity :: integer() | infinity,
    slot = false :: boolean(),
    upload = none :: none | #upload{}
}).

-record(shared, {
    alias :: reference(),
    owner_mref :: reference(),
    pool :: {pool, term()} | undefined
}).

-record(h3_data, {
    parent :: pid(),
    pool_mgr :: pid() | undefined,
    self :: pid(),
    host :: binary(),
    port :: inet:port_number(),
    ctx :: nquic:ctx() | undefined,
    socket :: nquic_socket:t() | undefined,
    h3_conn :: nhttp_h3:conn() | undefined,
    h3_scheme :: binary(),
    h3_authority :: binary(),
    requests :: #{reference() => #request_st{}},
    stream_index :: #{nhttp_lib:stream_id() => reference()},
    goaway_received :: boolean(),
    connect_timeout :: timeout(),
    request_timeout :: timeout(),
    idle_timeout :: timeout(),
    last_activity :: integer(),
    idle_check_timer_ref :: reference() | undefined,
    request_timeout_check_ref :: reference() | undefined,
    ready_waiters = [] :: [{{pid(), reference()}, integer()}],
    telemetry_config :: nhttpc_telemetry:otel_config(),
    telemetry_connect_start :: integer(),
    conn_ets :: ets:tid() | undefined,
    stream_slots :: nhttpc_stream_slots:slots() | undefined,
    gro_capable = false :: boolean(),
    gro_enabled = false :: boolean(),
    settings_received = false :: boolean(),
    held = #{} :: #{nhttp_lib:stream_id() => #held{}},
    shared = #{} :: #{nhttp_lib:stream_id() => #shared{}},
    watches = #{} :: #{reference() => {owner | feeder, nhttp_lib:stream_id()}},
    stream_guard = undefined :: {pid(), reference()} | undefined,
    alt_svc = off :: off | nhttpc_alt_svc:tracker(),
    alt_used = none :: binary() | none
}).

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-spec cancel(pid(), reference()) -> ok | {error, not_found}.
cancel(ConnPid, Ref) ->
    call(ConnPid, {cancel, Ref}, 5000).

-doc """
Wait until the connection is ready, at most `Timeout` milliseconds, then
return its protocol and the address of its peer.
""".
-spec info(pid(), timeout()) ->
    {ok, #{version := http3, peer := nhttp_lib:peer()}} | {error, nhttpc_error:any_reason()}.
info(ConnPid, Timeout) ->
    case wait_ready(ConnPid, Timeout) of
        ok -> call(ConnPid, info, 5000);
        {error, _} = Error -> Error
    end.

-spec ping(pid(), timeout()) -> pong | {error, nhttpc_error:any_reason()}.
ping(ConnPid, Timeout) ->
    call(ConnPid, ping, Timeout).

-doc """
Retire the connection: it takes no new request, serves the requests in
flight and exits `normal`. The pool sends it to move its connections to
another transport.
""".
-spec retire(pid()) -> ok.
retire(ConnPid) ->
    ConnPid ! '$nhttpc_retire',
    ok.

-spec send_async(pid(), nhttp_lib:request(), pid()) -> {ok, reference()}.
send_async(ConnPid, Request, CallerPid) ->
    send_async(ConnPid, Request, CallerPid, #{}).

-spec send_async(pid(), nhttp_lib:request(), pid(), nhttpc_conn:send_opts()) ->
    {ok, reference()}.
send_async(ConnPid, Request, CallerPid, Opts) ->
    StreamRef = make_ref(),
    ConnPid ! {send, StreamRef, Request, CallerPid, Opts},
    {ok, StreamRef}.

-spec start_link(conn_opts()) -> {ok, pid()} | {error, nhttpc_error:any_reason()}.
start_link(Opts) ->
    proc_lib:start_link(?MODULE, init, [{self(), Opts}]).

-spec stop(pid()) -> ok.
stop(ConnPid) ->
    MonRef = monitor(process, ConnPid),
    ConnPid ! {stop, self()},
    receive
        {'DOWN', MonRef, process, ConnPid, _Reason} -> ok
    after 5000 ->
        demonitor(MonRef, [flush]),
        exit(ConnPid, kill),
        ok
    end.

-spec wait_ready(pid(), timeout()) -> ok | {error, nhttpc_error:any_reason()}.
wait_ready(ConnPid, Timeout) ->
    call(ConnPid, wait_ready, Timeout).

%%%-----------------------------------------------------------------------------
%% CALL PROTOCOL
%%%-----------------------------------------------------------------------------
-spec call(pid(), term(), timeout()) -> term().
call(ConnPid, Request, Timeout) ->
    MonRef = monitor(process, ConnPid),
    Tag = MonRef,
    ConnPid ! {'$call', {self(), Tag}, Request},
    receive
        {Tag, Reply} ->
            demonitor(MonRef, [flush]),
            Reply;
        {'DOWN', MonRef, process, ConnPid, Reason} ->
            {error, {connection_died, Reason}}
    after Timeout ->
        demonitor(MonRef, [flush]),
        {error, timeout}
    end.

-spec reply({pid(), reference()}, term()) -> ok.
reply({Pid, Tag}, Reply) ->
    Pid ! {Tag, Reply},
    ok.

%%%-----------------------------------------------------------------------------
%% PROC_LIB INIT
%%%-----------------------------------------------------------------------------
-spec format_status(map()) -> map().
format_status(Status) ->
    case Status of
        #{state := {Phase, #h3_data{} = Data}} ->
            Status#{state := {Phase, sanitize_h3_data(Data)}};
        _ ->
            Status
    end.

-spec init({pid(), conn_opts()}) -> no_return().
init({Parent, Opts}) ->
    process_flag(trap_exit, true),
    Self = self(),
    PoolMgr = maps:get(pool_mgr, Opts, undefined),
    Host = maps:get(host, Opts),
    Port = maps:get(port, Opts),
    ConnectTimeout = maps:get(connect_timeout, Opts, 5000),
    RequestTimeout = maps:get(request_timeout, Opts, 30000),
    IdleTimeout = maps:get(idle_timeout, Opts, 60000),

    TelemetryConfig = nhttpc_telemetry:config(Opts),
    NormalizedHost = normalize_host(Host),
    TelemetryStartTime =
        case nhttpc_telemetry:enabled(TelemetryConfig) of
            false ->
                erlang:monotonic_time();
            true ->
                nhttpc_telemetry:client_connect_start(TelemetryConfig, #{
                    host => NormalizedHost,
                    port => Port,
                    transport => udp
                })
        end,

    H3Authority =
        case Port of
            443 -> NormalizedHost;
            _ -> <<NormalizedHost/binary, ":", (integer_to_binary(Port))/binary>>
        end,

    Data = #h3_data{
        parent = Parent,
        pool_mgr = PoolMgr,
        self = Self,
        host = NormalizedHost,
        port = Port,
        ctx = undefined,
        socket = undefined,
        h3_conn = undefined,
        h3_scheme = <<"https">>,
        h3_authority = H3Authority,
        requests = #{},
        stream_index = #{},
        goaway_received = false,
        connect_timeout = ConnectTimeout,
        request_timeout = RequestTimeout,
        idle_timeout = IdleTimeout,
        last_activity = erlang:monotonic_time(millisecond),
        idle_check_timer_ref = undefined,
        request_timeout_check_ref = undefined,
        ready_waiters = [],
        telemetry_config = TelemetryConfig,
        telemetry_connect_start = TelemetryStartTime,
        conn_ets = maps:get(conn_ets, Opts, undefined),
        stream_slots = maps:get(stream_slots, Opts, undefined),
        gro_capable = maps:get(gro, nquic_socket:capabilities()),
        alt_svc = alt_svc_tracker(NormalizedHost, Opts),
        alt_used = alt_used(NormalizedHost, Opts)
    },

    proc_lib:init_ack(Parent, {ok, Self}),

    ConnectDeadline = connect_deadline(ConnectTimeout),
    HostStr = binary_to_list(NormalizedHost),
    ConnectPort = maps:get(connect_port, Opts, Port),
    case connect_quic(HostStr, ConnectPort, Opts, quic_idle_timeout(IdleTimeout), ConnectTimeout) of
        {ok, Ctx0} ->
            HandshakeSocket = nquic_lib:ctx_socket(Ctx0),
            {Ctx1, OldSocket} =
                case nquic_lib:upgrade_to_connected(Ctx0) of
                    {ok, UpgradedCtx} ->
                        {UpgradedCtx, HandshakeSocket};
                    {error, _UpgradeReason} ->
                        {Ctx0, undefined}
                end,
            complete_h3_connection(Ctx1, OldSocket, ConnectDeadline, Data);
        {error, Reason} ->
            emit_connect_error(Data, Reason),
            notify_pool_error(Data, Reason),
            exit({shutdown, Reason})
    end.

-spec connect_quic(string(), inet:port_number(), conn_opts(), timeout(), timeout()) ->
    {ok, nquic:ctx()} | {error, nhttpc_error:any_reason()}.
connect_quic(HostStr, Port, Opts, IdleTimeout, ConnectTimeout) ->
    maybe
        {ok, Tls} ?= nhttpc_h3:client_tls_opts(Opts),
        QConnOpts = #{tls => Tls, idle_timeout => IdleTimeout, timeout => ConnectTimeout},
        nquic:connect(HostStr, Port, QConnOpts)
    end.

-spec system_code_change({atom(), #h3_data{}}, module(), term(), term()) ->
    {ok, {atom(), #h3_data{}}}.
system_code_change(State, _Module, _OldVsn, _Extra) ->
    {ok, State}.

-spec system_continue(pid(), [sys:debug_option()], {atom(), #h3_data{}}) -> no_return().
system_continue(_Parent, _Debug, {ready, Data}) ->
    ready_loop(Data);
system_continue(_Parent, _Debug, {draining, Data}) ->
    draining_loop(Data).

-spec system_get_state({atom(), #h3_data{}}) -> {ok, {atom(), #h3_data{}}}.
system_get_state(State) ->
    {ok, State}.

-spec system_terminate(term(), pid(), [sys:debug_option()], {atom(), #h3_data{}}) -> no_return().
system_terminate(Reason, _Parent, _Debug, {_State, #h3_data{ctx = Ctx}}) ->
    close_ctx(Ctx),
    exit(Reason).

%%%-----------------------------------------------------------------------------
%% H3 CONNECTION SETUP
%%%-----------------------------------------------------------------------------
-spec complete_h3_connection(
    nquic:ctx(), nquic_socket:t() | undefined, integer() | infinity, #h3_data{}
) -> no_return().
complete_h3_connection(Ctx, OldSocket, ConnectDeadline, Data) ->
    case init_h3_connection(Ctx) of
        {ok, H3Conn, Ctx1} ->
            Socket = nquic_lib:ctx_socket(Ctx1),
            Data1 = Data#h3_data{
                ctx = Ctx1,
                socket = Socket,
                h3_conn = H3Conn
            },
            Data1b = drain_handshake_socket(OldSocket, Data1),
            Data1c = drain_buffered_streams(Data1b),
            Data1d = await_peer_settings(Data1c, settings_wait_deadline(ConnectDeadline)),
            emit_connect_stop(Data1d),
            notify_pool_ready(Data1d),
            Data2 = start_idle_checker(touch_activity(Data1d)),
            reply_to_waiters(Data2#h3_data.ready_waiters, ok),
            enter_ready_loop(Data2#h3_data{ready_waiters = []});
        {error, Reason} ->
            close_ctx(Ctx),
            emit_connect_error(Data, Reason),
            notify_pool_error(Data, Reason),
            exit({shutdown, Reason})
    end.

-spec init_h3_connection(nquic:ctx()) ->
    {ok, nhttp_h3:conn(), nquic:ctx()} | {error, nhttpc_error:any_reason()}.
init_h3_connection(Ctx) ->
    H3Conn = nhttp_h3:new(client, #{
        qpack_max_table_capacity => ?QPACK_MAX_TABLE_CAPACITY,
        qpack_blocked_streams => ?QPACK_BLOCKED_STREAMS
    }),
    maybe
        {ok, CtrlId, Ctx1} ?= nquic_lib:open_stream(Ctx, #{type => uni}),
        {ok, EncId, Ctx2} ?= nquic_lib:open_stream(Ctx1, #{type => uni}),
        {ok, DecId, Ctx3} ?= nquic_lib:open_stream(Ctx2, #{type => uni}),
        {ok, H3Conn1, Actions} ?=
            nhttp_h3:init_local_streams(H3Conn, #{
                control => CtrlId,
                encoder => EncId,
                decoder => DecId
            }),
        {ok, Ctx4} ?= nhttpc_h3:execute_actions_flush(Ctx3, Actions),
        {ok, H3Conn1, Ctx4}
    end.

-spec reply_to_waiters([{{pid(), reference()}, integer()}], term()) -> ok.
reply_to_waiters([], _Reply) ->
    ok;
reply_to_waiters([{From, _Timestamp} | Rest], Reply) ->
    reply(From, Reply),
    reply_to_waiters(Rest, Reply).

%%%-----------------------------------------------------------------------------
%% ASYNC RECV MANAGEMENT
%%%-----------------------------------------------------------------------------
-doc """
Block until the peer's SETTINGS frame has been ingested or the deadline
elapses. The synchronous drains only catch the server's first 1-RTT
flight when it is already buffered by connect time; under load it can
arrive a moment later on the connected socket. Gating readiness on
SETTINGS lets the first request use the negotiated QPACK dynamic table
instead of falling back to static-only encoding. A non-conformant peer
that never sends SETTINGS still becomes ready (with default settings)
once the deadline passes rather than wedging the connection.
""".
-spec await_peer_settings(#h3_data{}, integer()) -> #h3_data{}.
await_peer_settings(#h3_data{settings_received = true} = Data, _Deadline) ->
    Data;
await_peer_settings(#h3_data{ctx = Ctx} = Data, Deadline) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    case Remaining > 0 of
        false ->
            Data;
        true ->
            case nquic_lib:recv_direct(Ctx, Remaining) of
                {ok, [], Ctx1} ->
                    await_peer_settings(Data#h3_data{ctx = Ctx1}, Deadline);
                {ok, QuicEvents, Ctx1} ->
                    #h3_data{ctx = Ctx2} =
                        Data1 = process_quic_events(QuicEvents, Data#h3_data{ctx = Ctx1}),
                    {ok, Ctx3} = nquic_lib:flush(nquic_lib:schedule_timers(Ctx2)),
                    await_peer_settings(Data1#h3_data{ctx = Ctx3}, Deadline);
                {error, _Reason, Ctx1} ->
                    Data#h3_data{ctx = Ctx1}
            end
    end.

-doc """
Process server-initiated streams whose data was buffered during the
synchronous QUIC handshake. The server's first 1-RTT flight (its
control-stream SETTINGS and the QPACK encoder/decoder stream type
prefixes) is consumed by the connect-time gen_statem before the
library context is handed over, so the `{stream_data, _}` events those
STREAM frames produced are dropped rather than delivered to this
process. The bytes remain in the context's stream buffers; replay them
through the normal H3 pipeline so peer SETTINGS are applied and the
server's QPACK encoder stream is read.
""".
-spec drain_buffered_streams(#h3_data{}) -> #h3_data{}.
drain_buffered_streams(#h3_data{ctx = Ctx} = Data) ->
    StreamIds = nquic_protocol:pending_stream_ids(nquic_lib:ctx_state(Ctx)),
    Data1 = lists:foldl(
        fun(StreamId, Acc) -> process_quic_event({stream_data, StreamId}, Acc) end,
        Data,
        lists:sort(StreamIds)
    ),
    flush_ctx_after_batch(Data1).

-doc """
Process datagrams buffered on the abandoned handshake socket.
`nquic_lib:upgrade_to_connected/1` opens a fresh connected socket and
leaves the original handshake socket behind. The peer's post-handshake
flight (handshake ACKs, `HANDSHAKE_DONE`, the server's first 1-RTT
packets such as H3 SETTINGS) can already be sitting in the handshake
socket's kernel buffer by the time the upgrade runs. Those datagrams
would never be read once the connection selects only on the new
socket, wedging the connection (the local QUIC state never retires its
handshake packets and the peer's stream data is never delivered). Feed
them through the normal QUIC/H3 pipeline before discarding the old
socket. `nquic_lib:handle_packet/3` routes by connection ID, so the
source socket is irrelevant; ACKs are flushed over the new socket.
""".
-spec drain_handshake_socket(nquic_socket:t() | undefined, #h3_data{}) -> #h3_data{}.
drain_handshake_socket(undefined, Data) ->
    Data;
drain_handshake_socket(OldSocket, Data) ->
    Data1 = drain_handshake_socket_loop(OldSocket, Data, ?MAX_HANDSHAKE_DRAIN_PACKETS),
    _ = socket:close(OldSocket),
    Data1.

-spec drain_handshake_socket_loop(nquic_socket:t(), #h3_data{}, non_neg_integer()) ->
    #h3_data{}.
drain_handshake_socket_loop(_OldSocket, Data, 0) ->
    Data;
drain_handshake_socket_loop(OldSocket, #h3_data{ctx = Ctx} = Data, Remaining) ->
    case nquic_socket:recv_now(OldSocket) of
        {ok, {Source, PacketBin}} ->
            case nquic_lib:handle_packet(Ctx, Source, PacketBin) of
                {ok, QuicEvents, Ctx1} ->
                    {ok, Ctx2} = nquic_lib:flush(Ctx1),
                    Data1 = process_quic_events(QuicEvents, Data#h3_data{ctx = Ctx2}),
                    drain_handshake_socket_loop(OldSocket, Data1, Remaining - 1);
                {error, _Reason, Ctx1} ->
                    Data#h3_data{ctx = Ctx1}
            end;
        {select, _SelectInfo} ->
            Data;
        {error, _Reason} ->
            Data
    end.

-spec connect_deadline(timeout()) -> integer() | infinity.
connect_deadline(infinity) -> infinity;
connect_deadline(ConnectTimeout) -> erlang:monotonic_time(millisecond) + ConnectTimeout.

-doc """
The end of the wait for the SETTINGS of the peer. The QUIC handshake and
that wait share `connect_timeout`, so a connection is ready or failed at
its connect deadline. Without a deadline the wait is
`DEFAULT_SETTINGS_WAIT_MS`.
""".
-spec settings_wait_deadline(integer() | infinity) -> integer().
settings_wait_deadline(infinity) ->
    erlang:monotonic_time(millisecond) + ?DEFAULT_SETTINGS_WAIT_MS;
settings_wait_deadline(ConnectDeadline) ->
    ConnectDeadline.

-spec start_recv(#h3_data{}) -> #h3_data{}.
start_recv(#h3_data{socket = Socket, gro_enabled = true} = Data) ->
    case nquic_socket:recv_msg_now(Socket) of
        {ok, {Source, PacketBin, Ctrl}} ->
            GsoSize = nquic_socket:get_gso_size_from_cmsg(Ctrl),
            self() ! {immediate_packet, Source, PacketBin, GsoSize},
            Data;
        {select, _SelectInfo} ->
            Data;
        {error, _Reason} ->
            Data
    end;
start_recv(#h3_data{socket = Socket} = Data) ->
    case nquic_socket:recv_now(Socket) of
        {ok, {Source, PacketBin}} ->
            self() ! {immediate_packet, Source, PacketBin, undefined},
            Data;
        {select, _SelectInfo} ->
            Data;
        {error, _Reason} ->
            Data
    end.

%%%-----------------------------------------------------------------------------
%% READY LOOP
%%%-----------------------------------------------------------------------------
-spec enter_ready_loop(#h3_data{}) -> no_return().
enter_ready_loop(Data) ->
    ready_loop(start_recv(Data)).

-spec ready_loop(#h3_data{}) -> no_return().
ready_loop(#h3_data{parent = Parent, socket = Socket} = Data) ->
    receive
        {send, StreamRef, Request, CallerPid, Opts} ->
            Batch = drain_sends([{StreamRef, Request, CallerPid, Opts}], ?MAX_H3_BATCH),
            Data1 = process_h3_batch(Batch, Data),
            ready_loop(Data1);
        {'$nhttpc_upload', MRef, Piece} ->
            ready_loop(flush_ctx_after_batch(handle_upload(MRef, Piece, Data)));
        {'DOWN', MRef, process, _Pid, Reason} ->
            ready_loop(flush_ctx_after_batch(handle_down(MRef, Reason, Data)));
        {'$socket', Socket, select, _SelectInfo} ->
            handle_socket_ready(Data, ready);
        {'$socket', Socket, abort, _Info} ->
            fail_all_requests(Data, {quic_closed, socket_abort}),
            notify_pool_error(Data, {quic_closed, socket_abort}),
            exit(normal);
        {immediate_packet, Source, PacketBin, GsoSize} ->
            handle_incoming_packet(Source, PacketBin, GsoSize, Data, ready);
        {quic_timeout, Type} ->
            handle_quic_timeout(Type, Data, ready);
        check_request_timeouts ->
            case has_pending_requests(Data) of
                false ->
                    ready_loop(stop_request_timeout_checker(Data));
                true ->
                    ready_loop(handle_check_request_timeouts(Data))
            end;
        check_idle ->
            case has_pending_requests(Data) of
                true ->
                    ready_loop(Data#h3_data{idle_check_timer_ref = undefined});
                false ->
                    handle_check_idle_ready(Data)
            end;
        {'$call', From, {cancel, Ref}} ->
            Data1 = handle_cancel_request(Ref, From, Data),
            ready_loop(Data1);
        {'$nhttpc_cancel', Ref, From} ->
            Data1 = handle_unified_cancel(Ref, From, Data),
            ready_loop(Data1);
        '$nhttpc_retire' ->
            maybe_state_transition_ready(start_retire(Data));
        {'$call', From, wait_ready} ->
            reply(From, ok),
            ready_loop(Data);
        {'$call', From, ping} ->
            reply(From, pong),
            ready_loop(Data);
        {'$call', From, info} ->
            reply(From, {ok, #{version => http3, peer => peer(Data)}}),
            ready_loop(Data);
        {stop, _From} ->
            close_ctx(Data#h3_data.ctx),
            exit(normal);
        {'EXIT', Parent, Reason} ->
            fail_all_requests(Data, {connection_died, Reason}),
            close_ctx(Data#h3_data.ctx),
            exit(Reason);
        {'EXIT', _Pid, normal} ->
            ready_loop(Data);
        {'EXIT', _Pid, shutdown} ->
            ready_loop(Data);
        {'EXIT', _Pid, {shutdown, _}} ->
            ready_loop(Data);
        {'EXIT', _Pid, Reason} ->
            fail_all_requests(Data, {quic_closed, Reason}),
            notify_pool_error(Data, {quic_closed, Reason}),
            exit(Reason);
        {system, From, Request} ->
            sys:handle_system_msg(Request, From, Parent, ?MODULE, [], {ready, Data})
    end.

%%%-----------------------------------------------------------------------------
%% DRAINING LOOP
%%%-----------------------------------------------------------------------------
-spec draining_loop(#h3_data{}) -> no_return().
draining_loop(#h3_data{parent = Parent, socket = Socket} = Data) ->
    receive
        {send, StreamRef, _Request, CallerPid, _Opts} ->
            {error, Reason} = nhttp_error:pool_draining(),
            ok = reject_send(StreamRef, CallerPid, Reason, Data),
            draining_loop(Data);
        {'$nhttpc_upload', MRef, Piece} ->
            maybe_state_transition_draining(
                flush_ctx_after_batch(handle_upload(MRef, Piece, Data))
            );
        {'DOWN', MRef, process, _Pid, Reason} ->
            maybe_state_transition_draining(flush_ctx_after_batch(handle_down(MRef, Reason, Data)));
        {'$socket', Socket, select, _SelectInfo} ->
            handle_socket_ready(Data, draining);
        {'$socket', Socket, abort, _Info} ->
            fail_all_requests(Data, {quic_closed, socket_abort}),
            exit(normal);
        {immediate_packet, Source, PacketBin, GsoSize} ->
            handle_incoming_packet(Source, PacketBin, GsoSize, Data, draining);
        {quic_timeout, Type} ->
            handle_quic_timeout(Type, Data, draining);
        check_request_timeouts ->
            maybe_state_transition_draining(handle_check_request_timeouts(Data));
        check_idle ->
            draining_loop(Data#h3_data{idle_check_timer_ref = undefined});
        {'$call', From, {cancel, Ref}} ->
            Data1 = handle_cancel_request(Ref, From, Data),
            draining_loop(Data1);
        {'$nhttpc_cancel', Ref, From} ->
            Data1 = handle_unified_cancel(Ref, From, Data),
            draining_loop(Data1);
        '$nhttpc_retire' ->
            draining_loop(Data);
        {'$call', From, wait_ready} ->
            reply(From, {error, draining}),
            draining_loop(Data);
        {'$call', From, ping} ->
            reply(From, {error, draining}),
            draining_loop(Data);
        {'$call', From, info} ->
            reply(From, {error, draining}),
            draining_loop(Data);
        {stop, _From} ->
            close_ctx(Data#h3_data.ctx),
            exit(normal);
        {'EXIT', Parent, Reason} ->
            fail_all_requests(Data, {connection_died, Reason}),
            close_ctx(Data#h3_data.ctx),
            exit(Reason);
        {'EXIT', _Pid, _Reason} ->
            draining_loop(Data);
        {system, From, Request} ->
            sys:handle_system_msg(Request, From, Parent, ?MODULE, [], {draining, Data})
    end.

%%%-----------------------------------------------------------------------------
%% OPPORTUNISTIC BATCHING
%%%-----------------------------------------------------------------------------
-spec drain_sends([send_item()], non_neg_integer()) -> [send_item()].
drain_sends(Acc, 0) ->
    lists:reverse(Acc);
drain_sends(Acc, Remaining) ->
    receive
        {send, StreamRef, Request, CallerPid, Opts} ->
            drain_sends([{StreamRef, Request, CallerPid, Opts} | Acc], Remaining - 1)
    after 0 ->
        lists:reverse(Acc)
    end.

-spec encode_h3_request_noflush(
    reference(), nhttp_lib:request(), pid(), nhttpc_conn:send_opts(), #h3_data{}
) ->
    {ok, #h3_data{}} | {error, term(), #h3_data{}}.
encode_h3_request_noflush(StreamRef, Request, CallerPid, Opts, Data) ->
    case send_refusal(Request, Opts) of
        none ->
            open_h3_request_noflush(StreamRef, Request, CallerPid, Opts, Data);
        Reason ->
            ok = reject_send(StreamRef, CallerPid, Reason, Data),
            {error, Reason, Data}
    end.

-doc """
Why this connection does not take a send, or `none`. It takes a stream
only for a body from a source that `nhttpc:request/2` collects, and no
body that is not iodata.
""".
-spec send_refusal(nhttp_lib:request(), nhttpc_conn:send_opts()) ->
    none | {invalid_opts | invalid_request, atom()}.
send_refusal(_Request, #{stream := #{collect := true, upload := _}}) ->
    none;
send_refusal(_Request, #{stream := _}) ->
    {invalid_opts, stream_requires_http2};
send_refusal(Request, _Opts) ->
    case nhttpc_h2:measure_body(maps:get(body, Request, <<>>)) of
        {ok, _BodySize} -> none;
        {error, invalid_body} -> {invalid_request, invalid_body}
    end.

-spec open_h3_request_noflush(
    reference(), nhttp_lib:request(), pid(), nhttpc_conn:send_opts(), #h3_data{}
) ->
    {ok, #h3_data{}} | {error, term(), #h3_data{}}.
open_h3_request_noflush(
    StreamRef,
    Request,
    CallerPid,
    Opts,
    #h3_data{
        ctx = Ctx,
        h3_conn = H3Conn,
        h3_scheme = Scheme,
        h3_authority = Authority,
        request_timeout = RequestTimeout,
        requests = Requests,
        stream_index = StreamIndex
    } = Data
) ->
    case nquic_lib:open_stream(Ctx, #{type => bidi}) of
        {ok, StreamId, Ctx1} ->
            Headers = with_alt_used(
                nhttpc_h3:request_to_h3_headers(Request, Scheme, Authority), Data#h3_data.alt_used
            ),
            Body = iolist_to_binary(maps:get(body, Request, <<>>)),
            Feeder = feeder(Opts),
            case nhttp_h3:send_headers(H3Conn, StreamId, Headers, headers_fin(Body, Feeder)) of
                {ok, H3Conn1, HdrActions} ->
                    Deadline = request_deadline(Opts, RequestTimeout),
                    ReqSt = make_request_st(
                        StreamRef, CallerPid, Request, StreamId, Deadline, Opts
                    ),
                    Data1 = Data#h3_data{
                        ctx = Ctx1,
                        h3_conn = H3Conn1,
                        requests = Requests#{StreamRef => ReqSt},
                        stream_index = StreamIndex#{StreamId => StreamRef}
                    },
                    Data2 = open_shared(StreamId, ReqSt, Feeder, Opts, Data1),
                    Data3 = send_body(StreamId, Body, Deadline, send_actions(HdrActions, Data2)),
                    {ok, start_request_timeout_checker(Data3)};
                {error, Reason} ->
                    ok = reject_send(StreamRef, CallerPid, {http3_error, Reason}, Data),
                    {error, Reason, Data#h3_data{ctx = Ctx1}}
            end;
        {error, Reason} ->
            ok = reject_send(StreamRef, CallerPid, {quic_error, Reason}, Data),
            {error, Reason, Data}
    end.

-spec headers_fin(binary(), pid() | none) -> nhttp_h3:fin().
headers_fin(<<>>, none) -> fin;
headers_fin(_Body, _Feeder) -> nofin.

-spec feeder(nhttpc_conn:send_opts()) -> pid() | none.
feeder(#{stream := #{upload := Feeder}}) -> Feeder;
feeder(_Opts) -> none.

-doc """
The deadline of a request: the `request_deadline` of the send, which
can be `infinity`, or the `request_timeout` of the connection from now.
""".
-spec request_deadline(nhttpc_conn:send_opts(), timeout()) -> integer() | infinity.
request_deadline(#{request_deadline := Deadline}, _RequestTimeout) ->
    Deadline;
request_deadline(_Opts, RequestTimeout) ->
    erlang:monotonic_time(millisecond) + RequestTimeout.

-spec flush_ctx_after_batch(#h3_data{}) -> #h3_data{}.
flush_ctx_after_batch(#h3_data{ctx = Ctx} = Data) ->
    {ok, Ctx1} = nquic_lib:flush(Ctx),
    Data#h3_data{ctx = Ctx1}.

-spec process_h3_batch([send_item(), ...], #h3_data{}) -> #h3_data{}.
process_h3_batch(Batch, Data) ->
    Data1 = lists:foldl(
        fun({StreamRef, Request, CallerPid, Opts}, AccData) ->
            case encode_h3_request_noflush(StreamRef, Request, CallerPid, Opts, AccData) of
                {ok, AccData1} -> AccData1;
                {error, _Reason, AccData1} -> AccData1
            end
        end,
        Data,
        Batch
    ),
    flush_ctx_after_batch(Data1).

%%%-----------------------------------------------------------------------------
%% HELD FRAMES
%%%-----------------------------------------------------------------------------
-doc """
Send the actions of the codec. Each frame goes behind the frames that
its stream holds, and the octets that QUIC does not take wait in the
stream for `{stream_writable, StreamId}`. A flow control limit never
fails a request.
""".
-spec send_actions([nhttp_h3:action()], #h3_data{}) -> #h3_data{}.
send_actions([], Data) ->
    Data;
send_actions([{send, StreamId, Frame} | Rest], Data) ->
    send_actions(Rest, hold_frame(StreamId, {Frame, nofin}, Data));
send_actions([{send_fin, StreamId, Frame} | Rest], Data) ->
    send_actions(Rest, hold_frame(StreamId, {Frame, fin}, Data));
send_actions([{close_connection, Code, _Reason} | _Rest], #h3_data{ctx = Ctx} = Data) ->
    fail_all_requests(Data, {h3_connection_error, Code}),
    ok = nquic_lib:shutdown(Ctx, Code, <<>>),
    exit({error, {h3_connection_error, Code}}).

-spec hold_frame(nhttp_lib:stream_id(), {iodata(), nhttp_h3:fin()}, #h3_data{}) -> #h3_data{}.
hold_frame(StreamId, Frame, #h3_data{held = Held} = Data) ->
    #held{frames = Frames} = Box = maps:get(StreamId, Held, #held{}),
    pump(StreamId, Box#held{frames = Frames ++ [Frame]}, Data).

-doc """
Give the body of a request to its stream. The body is cut into DATA
frames as QUIC takes them, so the stream holds the body once.
""".
-spec send_body(nhttp_lib:stream_id(), binary(), integer() | infinity, #h3_data{}) -> #h3_data{}.
send_body(_StreamId, <<>>, _Deadline, Data) ->
    Data;
send_body(StreamId, Body, Deadline, #h3_data{held = Held} = Data) ->
    Box = maps:get(StreamId, Held, #held{}),
    pump(StreamId, Box#held{body = Body, deadline = Deadline}, Data).

-doc """
Offer the held frames of a stream in order, then the frames cut from its
body, until QUIC takes less than a whole frame. nquic then marks the
stream, and `{stream_writable, StreamId}` resumes it. A stream that
holds nothing leaves the map, unless its body comes from a source: that
stream asks the upload process for its next piece, one piece at a time.
""".
-spec pump(nhttp_lib:stream_id(), #held{}, #h3_data{}) -> #h3_data{}.
pump(StreamId, #held{frames = [{Frame, Fin} | Frames]} = Box, #h3_data{ctx = Ctx} = Data) ->
    case nhttpc_h3:offer_capped(Ctx, StreamId, Frame, Fin) of
        {sent, Ctx1} ->
            pump(StreamId, Box#held{frames = Frames}, Data#h3_data{ctx = Ctx1});
        {partial, Tail, Ctx1} ->
            store_held(StreamId, Box#held{frames = [{Tail, Fin} | Frames]}, Data#h3_data{ctx = Ctx1});
        {error, stream_closed, Ctx1} ->
            drop_held(StreamId, Data#h3_data{ctx = Ctx1});
        {error, Reason, Ctx1} ->
            fail_send(StreamId, nhttpc_error:stream_error({protocol, Reason}), Data#h3_data{
                ctx = Ctx1
            })
    end;
pump(StreamId, #held{frames = [], body = none, upload = none}, Data) ->
    drop_held(StreamId, Data);
pump(StreamId, #held{frames = [], body = none, upload = #upload{demanded = true}} = Box, Data) ->
    store_held(StreamId, Box, Data);
pump(StreamId, #held{frames = [], body = none, upload = #upload{} = Upload} = Box, Data) ->
    #upload{feeder = Feeder, mref = MRef} = Upload,
    ok = nhttpc_upload:demand(Feeder, MRef, ?UPLOAD_PIECE),
    store_held(StreamId, Box#held{upload = Upload#upload{demanded = true}}, Data);
pump(StreamId, #held{frames = [], body = Body, upload = Upload} = Box, Data) ->
    #h3_data{h3_conn = H3Conn} = Data,
    case nhttpc_h3:next_body_frame(H3Conn, StreamId, Body, last_body_fin(Upload)) of
        {ok, H3Conn1, Actions, Rest} ->
            Box1 = Box#held{frames = action_frames(Actions), body = body_rest(Rest)},
            pump(StreamId, Box1, Data#h3_data{h3_conn = H3Conn1});
        {error, Reason} ->
            fail_send(StreamId, nhttpc_error:from_h3(Reason), Data)
    end.

-spec action_frames([nhttp_h3:action()]) -> [{iodata(), nhttp_h3:fin()}].
action_frames([]) -> [];
action_frames([{send, _StreamId, Frame} | Rest]) -> [{Frame, nofin} | action_frames(Rest)];
action_frames([{send_fin, _StreamId, Frame} | Rest]) -> [{Frame, fin} | action_frames(Rest)].

-spec body_rest(binary()) -> none | binary().
body_rest(<<>>) -> none;
body_rest(Rest) -> Rest.

-doc "The last frame of a whole body ends the stream. A piece of a source does not.".
-spec last_body_fin(none | #upload{}) -> nhttp_h3:fin().
last_body_fin(none) -> fin;
last_body_fin(#upload{}) -> nofin.

-doc """
Reset the send side of a stream that the peer reset while body octets
wait. The request failed, so the rest of the body has no reader.
""".
-spec stop_held_body(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
stop_held_body(StreamId, #h3_data{held = Held} = Data) when is_map_key(StreamId, Held) ->
    reset_stream_with_code(StreamId, h3_request_cancelled, Data);
stop_held_body(_StreamId, Data) ->
    Data.

-spec store_held(nhttp_lib:stream_id(), #held{}, #h3_data{}) -> #h3_data{}.
store_held(StreamId, Box, #h3_data{held = Held} = Data) ->
    Data#h3_data{held = Held#{StreamId => Box}}.

-doc """
Forget what a stream holds, and stop the upload process of its body. A
stream whose response ended before its body holds the stream slot of its
request, and gives it back here. Its request checked in already, so the
pool hears of the slot from here.
""".
-spec drop_held(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
drop_held(StreamId, #h3_data{held = Held} = Data) ->
    case maps:take(StreamId, Held) of
        {#held{slot = Slot, upload = Upload}, Rest} ->
            Data1 = stop_upload(Upload, Data#h3_data{held = Rest}),
            ok = release_held_slot(Slot, Data1),
            close_shared(StreamId, Data1);
        error ->
            Data
    end.

-spec release_held_slot(boolean(), #h3_data{}) -> ok.
release_held_slot(true, Data) ->
    ok = release_stream_slot(Data),
    notify_pool_released(Data);
release_held_slot(false, _Data) ->
    ok.

-doc """
End a stream whose send failed for a reason other than flow control, or
whose source failed. A request stream fails only its own request, and a
request that has its response leaves the failure to the log. A uni
stream of the client carries the control or a QPACK stream, so the
connection cannot go on.
""".
-spec fail_send(nhttp_lib:stream_id(), {error, nhttpc_error:any_reason()}, #h3_data{}) ->
    #h3_data{}.
fail_send(StreamId, _Error, Data) when StreamId band 2#10 =:= 2#10 ->
    close_on_connection_error(h3_internal_error, Data);
fail_send(StreamId, Error, Data) ->
    Data1 = drop_held(StreamId, Data),
    case find_request_by_stream(StreamId, Data1) of
        {ok, Ref, ReqSt} ->
            abort_stream(Ref, StreamId, ReqSt, Error, Data1);
        error ->
            ok = nhttpc_upload:report_late_failure(http3, StreamId, {ok, peer(Data1)}, Error),
            reset_stream_with_code(StreamId, h3_request_cancelled, Data1)
    end.

-doc """
Reset the streams whose request ended before the body did and whose
request deadline passed.
""".
-spec expire_held(integer(), #h3_data{}) -> #h3_data{}.
expire_held(Now, #h3_data{held = Held} = Data) ->
    maps:fold(
        fun
            (StreamId, #held{deadline = Deadline}, Acc) when
                is_integer(Deadline), Now >= Deadline
            ->
                reset_stream_with_code(StreamId, h3_request_cancelled, Acc);
            (_StreamId, #held{}, Acc) ->
                Acc
        end,
        Data,
        Held
    ).

-spec has_held_body(maps:iterator(nhttp_lib:stream_id(), #held{})) -> boolean().
has_held_body(Iter) ->
    case maps:next(Iter) of
        none -> false;
        {_StreamId, #held{upload = #upload{}}, _Next} -> true;
        {_StreamId, #held{deadline = infinity}, Next} -> has_held_body(Next);
        {_StreamId, #held{}, _Next} -> true
    end.

%%%-----------------------------------------------------------------------------
%% REQUEST BODY FROM A SOURCE
%%%-----------------------------------------------------------------------------
-doc """
Start the stream mode of a request whose body comes from a source: tell
the owner that the stream is open, register the stream with the guard,
monitor the owner and the upload process, and give the stream a box
that asks for the first piece once the HEADERS frame is out.
""".
-spec open_shared(
    nhttp_lib:stream_id(), #request_st{}, pid() | none, nhttpc_conn:send_opts(), #h3_data{}
) -> #h3_data{}.
open_shared(_StreamId, _ReqSt, none, _Opts, Data) ->
    Data;
open_shared(StreamId, ReqSt, Feeder, #{stream := StreamOpts}, Data) ->
    #request_st{stream_ref = Alias, caller_pid = Owner, deadline = Deadline} = ReqSt,
    #h3_data{self = Self, shared = Shared, watches = Watches} = Data1 = ensure_stream_guard(Data),
    ok = nhttpc_stream_guard:opened(guard_pid(Data1), stream_handle(Alias, Self), Alias, Feeder),
    Owner ! {nhttpc_stream_opened, Self, Alias},
    OwnerMRef = erlang:monitor(process, Owner),
    FeederMRef = erlang:monitor(process, Feeder),
    Stream = #shared{alias = Alias, owner_mref = OwnerMRef, pool = stream_pool(StreamOpts)},
    Box = #held{deadline = Deadline, upload = #upload{feeder = Feeder, mref = FeederMRef}},
    store_held(StreamId, Box, Data1#h3_data{
        shared = Shared#{StreamId => Stream},
        watches = Watches#{OwnerMRef => {owner, StreamId}, FeederMRef => {feeder, StreamId}}
    }).

-spec stream_pool(nhttpc_conn:stream_opts()) -> {pool, term()} | undefined.
stream_pool(#{pool := PoolRef}) -> {pool, PoolRef};
stream_pool(_StreamOpts) -> undefined.

-doc """
Take one answer of an upload process. The monitor of that process names
its demand, so an answer for a stream that ended finds no watch.
""".
-spec handle_upload(reference(), nhttpc_upload:piece(), #h3_data{}) -> #h3_data{}.
handle_upload(MRef, Piece, #h3_data{watches = Watches, held = Held} = Data) ->
    case Watches of
        #{MRef := {feeder, StreamId}} ->
            #{StreamId := #held{upload = #upload{} = Upload} = Box} = Held,
            take_piece(Piece, StreamId, Box#held{upload = Upload#upload{demanded = false}}, Data);
        #{} ->
            Data
    end.

-doc """
Send a piece behind what the stream holds. `fin` ends the body with an
empty DATA frame that carries FIN, and the upload process exits by
itself.
""".
-spec take_piece(nhttpc_upload:piece(), nhttp_lib:stream_id(), #held{}, #h3_data{}) ->
    #h3_data{}.
take_piece({data, Octets}, StreamId, Box, Data) ->
    pump(StreamId, Box#held{body = Octets}, Data);
take_piece(fin, StreamId, #held{upload = Upload} = Box, Data) ->
    pump(StreamId, Box#held{body = <<>>, upload = none}, unwatch_upload(Upload, Data));
take_piece({error, Reason}, StreamId, _Box, Data) ->
    fail_send(StreamId, nhttp_error:upload_error(Reason), Data).

-doc """
A monitor of this process fired. The upload process fails its stream
when it exits before the end of the body. The owner of a stream that
exits cancels the stream. A guard that exits is started again.
""".
-spec handle_down(reference(), term(), #h3_data{}) -> #h3_data{}.
handle_down(MRef, Reason, #h3_data{watches = Watches} = Data) ->
    case Watches of
        #{MRef := {feeder, StreamId}} ->
            fail_send(StreamId, nhttp_error:upload_error(Reason), Data);
        #{MRef := {owner, StreamId}} ->
            owner_gone(StreamId, Data);
        #{} ->
            handle_stream_guard_down(MRef, Data)
    end.

-doc """
Cancel the stream of an owner that exited. An open request is reset in
both directions. A body that still sends after its response is reset.
""".
-spec owner_gone(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
owner_gone(StreamId, Data) ->
    case find_request_by_stream(StreamId, Data) of
        {ok, Ref, _ReqSt} -> complete_request(Ref, StreamId, reset_request_stream(StreamId, Data));
        error -> stop_held_body(StreamId, Data)
    end.

-spec stop_upload(none | #upload{}, #h3_data{}) -> #h3_data{}.
stop_upload(none, Data) ->
    Data;
stop_upload(#upload{feeder = Feeder} = Upload, Data) ->
    ok = nhttpc_upload:stop(Feeder),
    unwatch_upload(Upload, Data).

-spec unwatch_upload(#upload{}, #h3_data{}) -> #h3_data{}.
unwatch_upload(#upload{mref = MRef}, #h3_data{watches = Watches} = Data) ->
    true = erlang:demonitor(MRef, [flush]),
    Data#h3_data{watches = maps:remove(MRef, Watches)}.

-doc """
The request of a stream in stream mode ended: the owner got its last
event. The pool hears of the checkin here, one time for each stream.
""".
-spec end_shared_request(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
end_shared_request(StreamId, #h3_data{shared = Shared, self = Self} = Data) ->
    case Shared of
        #{StreamId := #shared{pool = Pool}} ->
            ok = pool_checkin(Pool, Self),
            close_shared(StreamId, Data);
        #{} ->
            Data
    end.

-doc """
Forget a stream in stream mode when its request ended and its stream
holds nothing more to send. The guard and the monitor of the owner
cover the stream until then.
""".
-spec close_shared(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
close_shared(StreamId, #h3_data{stream_index = Index, held = Held} = Data) when
    is_map_key(StreamId, Index); is_map_key(StreamId, Held)
->
    Data;
close_shared(StreamId, #h3_data{shared = Shared, watches = Watches, self = Self} = Data) ->
    case maps:take(StreamId, Shared) of
        {#shared{alias = Alias, owner_mref = OwnerMRef}, Rest} ->
            ok = nhttpc_stream_guard:closed(guard_pid(Data), stream_handle(Alias, Self)),
            true = erlang:demonitor(OwnerMRef, [flush]),
            Data#h3_data{shared = Rest, watches = maps:remove(OwnerMRef, Watches)};
        error ->
            Data
    end.

-spec pool_checkin({pool, term()} | undefined, pid()) -> ok.
pool_checkin(undefined, _Self) ->
    ok;
pool_checkin({pool, PoolRef}, Self) ->
    nhttpc_pool:checkin_fast(PoolRef, Self).

-spec stream_handle(reference(), pid()) -> nhttpc:handle().
stream_handle(Alias, Self) ->
    nhttpc_handle:new_shared(Self, Alias, stream).

-spec stream_data(#request_st{}, binary(), pid()) -> ok.
stream_data(_ReqSt, <<>>, _Self) ->
    ok;
stream_data(ReqSt, Chunk, Self) ->
    stream_event(ReqSt, {data, Chunk, more}, Self).

-spec stream_event(#request_st{}, nhttpc:event(), pid()) -> ok.
stream_event(#request_st{stream_ref = Alias, caller_pid = Owner}, Event, Self) ->
    Owner ! {nhttpc, stream_handle(Alias, Self), Event},
    ok.

-doc """
Send the last event of a stream through the alias of its owner. The
alias takes one message, so the owner gets one last event when this
process and the guard both send one.
""".
-spec last_stream_event(#request_st{}, nhttpc:event(), pid()) -> ok.
last_stream_event(#request_st{stream_ref = Alias}, Event, Self) ->
    Alias ! {nhttpc, stream_handle(Alias, Self), Event},
    ok.

-spec end_stream_on_fin(
    nhttp_h3:fin(), reference(), nhttp_lib:stream_id(), #request_st{}, #h3_data{}
) -> #h3_data{}.
end_stream_on_fin(fin, Ref, StreamId, ReqSt, #h3_data{self = Self} = Data) ->
    ok = last_stream_event(ReqSt, {done, normal}, Self),
    complete_request(Ref, StreamId, Data);
end_stream_on_fin(nofin, Ref, _StreamId, ReqSt, Data) ->
    update_request(Ref, ReqSt, Data).

-spec ensure_stream_guard(#h3_data{}) -> #h3_data{}.
ensure_stream_guard(#h3_data{stream_guard = undefined, self = Self} = Data) ->
    {ok, Guard} = nhttpc_stream_guard:start(Self),
    Data#h3_data{stream_guard = {Guard, erlang:monitor(process, Guard)}};
ensure_stream_guard(Data) ->
    Data.

-spec guard_pid(#h3_data{}) -> pid().
guard_pid(#h3_data{stream_guard = {Guard, _MRef}}) ->
    Guard.

-doc """
Start a new guard when the guard exits, and register with it each
stream in stream mode, with the upload process that still runs for it.
""".
-spec handle_stream_guard_down(reference(), #h3_data{}) -> #h3_data{}.
handle_stream_guard_down(MRef, #h3_data{stream_guard = {_Guard, MRef}} = Data) ->
    #h3_data{shared = Shared, held = Held, self = Self} =
        Data1 = ensure_stream_guard(Data#h3_data{stream_guard = undefined}),
    Guard = guard_pid(Data1),
    ok = maps:foreach(
        fun(StreamId, #shared{alias = Alias}) ->
            nhttpc_stream_guard:opened(
                Guard, stream_handle(Alias, Self), Alias, held_feeder(StreamId, Held)
            )
        end,
        Shared
    ),
    Data1;
handle_stream_guard_down(_MRef, Data) ->
    Data.

-spec held_feeder(nhttp_lib:stream_id(), #{nhttp_lib:stream_id() => #held{}}) ->
    pid() | undefined.
held_feeder(StreamId, Held) ->
    case Held of
        #{StreamId := #held{upload = #upload{feeder = Feeder}}} -> Feeder;
        #{} -> undefined
    end.

%%%-----------------------------------------------------------------------------
%% SOCKET RECV HANDLING
%%%-----------------------------------------------------------------------------
-spec drain_gro(#h3_data{}, ready | draining, [nquic_protocol:event()]) -> no_return().
drain_gro(#h3_data{socket = Socket} = Data, Loop, RevEvents) ->
    case nquic_socket:recv_msg_now(Socket) of
        {ok, {Source, PacketBin, Ctrl}} ->
            GsoSize = nquic_socket:get_gso_size_from_cmsg(Ctrl),
            drain_gro_packet(Source, PacketBin, GsoSize, Data, Loop, RevEvents);
        {select, _SelectInfo} ->
            finish_drain(Data, Loop, RevEvents);
        {error, _Reason} ->
            fail_all_requests(Data, {quic_closed, recv_error}),
            exit(normal)
    end.

-spec drain_gro_packet(
    nquic_socket:sockaddr(),
    binary(),
    undefined | pos_integer(),
    #h3_data{},
    ready | draining,
    [nquic_protocol:event()]
) -> no_return().
drain_gro_packet(Source, PacketBin, undefined, #h3_data{ctx = Ctx} = Data, Loop, RevEvents) ->
    case nquic_lib:handle_packet_notimers(Ctx, Source, PacketBin) of
        {ok, QuicEvents, Ctx1} ->
            drain_gro(Data#h3_data{ctx = Ctx1}, Loop, lists:reverse(QuicEvents, RevEvents));
        {error, Reason, Ctx1} ->
            fail_all_requests(Data#h3_data{ctx = Ctx1}, {quic_error, Reason}),
            exit({error, Reason})
    end;
drain_gro_packet(Source, Buf, GsoSize, #h3_data{ctx = Ctx} = Data, Loop, RevEvents) ->
    {ok, QuicEvents, Ctx1} = nquic_lib:handle_packet_batch_notimers(
        Ctx, Source, Buf, GsoSize, not_ect
    ),
    drain_gro(Data#h3_data{ctx = Ctx1}, Loop, lists:reverse(QuicEvents, RevEvents)).

-spec drain_plain(#h3_data{}, ready | draining, [nquic_protocol:event()]) -> no_return().
drain_plain(#h3_data{socket = Socket, ctx = Ctx} = Data, Loop, RevEvents) ->
    case nquic_socket:recv_now(Socket) of
        {ok, {Source, PacketBin}} ->
            case nquic_lib:handle_packet_notimers(Ctx, Source, PacketBin) of
                {ok, QuicEvents, Ctx1} ->
                    Data1 = Data#h3_data{ctx = Ctx1},
                    RevEvents1 = lists:reverse(QuicEvents, RevEvents),
                    case should_enable_gro(Data1, PacketBin) of
                        true ->
                            ok = nquic_socket:set_gro(Socket, true),
                            drain_gro(Data1#h3_data{gro_enabled = true}, Loop, RevEvents1);
                        false ->
                            drain_plain(Data1, Loop, RevEvents1)
                    end;
                {error, Reason, Ctx1} ->
                    fail_all_requests(Data#h3_data{ctx = Ctx1}, {quic_error, Reason}),
                    exit({error, Reason})
            end;
        {select, _SelectInfo} ->
            finish_drain(Data, Loop, RevEvents);
        {error, _Reason} ->
            fail_all_requests(Data, {quic_closed, recv_error}),
            exit(normal)
    end.

-spec drain_socket(#h3_data{}, ready | draining, [nquic_protocol:event()]) -> no_return().
drain_socket(#h3_data{gro_enabled = true} = Data, Loop, RevEvents) ->
    drain_gro(Data, Loop, RevEvents);
drain_socket(Data, Loop, RevEvents) ->
    drain_plain(Data, Loop, RevEvents).

-spec finish_drain(#h3_data{}, ready | draining, [nquic_protocol:event()]) -> no_return().
finish_drain(Data, Loop, RevEvents) ->
    #h3_data{ctx = Ctx} = Data1 = process_quic_events(lists:reverse(RevEvents), Data),
    Ctx1 = nquic_lib:schedule_timers(Ctx),
    {ok, Ctx2} = nquic_lib:flush(Ctx1),
    maybe_state_transition(Data1#h3_data{ctx = Ctx2}, Loop).

-spec handle_incoming_packet(
    nquic_socket:sockaddr(), binary(), undefined | pos_integer(), #h3_data{}, ready | draining
) -> no_return().
handle_incoming_packet(Source, PacketBin, undefined, #h3_data{ctx = Ctx} = Data, Loop) ->
    case nquic_lib:handle_packet_notimers(Ctx, Source, PacketBin) of
        {ok, QuicEvents, Ctx1} ->
            drain_socket(Data#h3_data{ctx = Ctx1}, Loop, lists:reverse(QuicEvents));
        {error, Reason, Ctx1} ->
            fail_all_requests(Data#h3_data{ctx = Ctx1}, {quic_error, Reason}),
            exit({error, Reason})
    end;
handle_incoming_packet(Source, Buf, GsoSize, #h3_data{ctx = Ctx} = Data, Loop) ->
    {ok, QuicEvents, Ctx1} = nquic_lib:handle_packet_batch_notimers(
        Ctx, Source, Buf, GsoSize, not_ect
    ),
    drain_socket(Data#h3_data{ctx = Ctx1}, Loop, lists:reverse(QuicEvents)).

-spec handle_quic_timeout(nquic_protocol:timer_type(), #h3_data{}, ready | draining) ->
    no_return().
handle_quic_timeout(Type, #h3_data{ctx = Ctx} = Data, Loop) ->
    case nquic_lib:timeout(Ctx, Type) of
        {ok, QuicEvents, Ctx1} ->
            Data1 = Data#h3_data{ctx = Ctx1},
            Data2 = process_quic_events(QuicEvents, Data1),
            maybe_state_transition(flush_ctx_after_batch(Data2), Loop);
        {error, _Reason, Ctx1} ->
            fail_all_requests(Data#h3_data{ctx = Ctx1}, {quic_error, timeout_error}),
            exit(normal)
    end.

-spec handle_socket_ready(#h3_data{}, ready | draining) -> no_return().
handle_socket_ready(Data, Loop) ->
    drain_socket(Data, Loop, []).

-spec should_enable_gro(#h3_data{}, binary()) -> boolean().
should_enable_gro(#h3_data{gro_capable = true}, PacketBin) ->
    byte_size(PacketBin) >= ?GRO_ACTIVATION_BYTES;
should_enable_gro(_Data, _PacketBin) ->
    false.

%%%-----------------------------------------------------------------------------
%% QUIC EVENT -> H3 EVENT PROCESSING
%%%-----------------------------------------------------------------------------
-spec process_quic_event(nquic_protocol:event(), #h3_data{}) -> #h3_data{}.
process_quic_event({stream_data, StreamId}, #h3_data{ctx = Ctx} = Data) ->
    case nquic_lib:recv(Ctx, StreamId) of
        {ok, Bin, IsFin, Ctx1} ->
            recv_stream_data(StreamId, Bin, bool_to_fin(IsFin), Data#h3_data{ctx = Ctx1});
        {error, _Reason} ->
            Data
    end;
process_quic_event({stream_opened, StreamId}, #h3_data{h3_conn = H3Conn} = Data) ->
    case nhttpc_h3:peer_stream_opened(H3Conn, StreamId) of
        {ok, H3Conn1} ->
            Data#h3_data{h3_conn = H3Conn1};
        {error, {stream_error, _SId, Code, _Msg}} ->
            reset_stream_with_code(StreamId, Code, Data);
        {error, {connection_error, Code, _Msg}} ->
            close_on_connection_error(Code, Data)
    end;
process_quic_event({stream_reset, StreamId, ErrorCode}, #h3_data{h3_conn = H3Conn} = Data) ->
    {ok, H3Events, H3Conn1} = nhttp_h3:stream_reset(H3Conn, StreamId, ErrorCode),
    Data1 = Data#h3_data{h3_conn = H3Conn1},
    process_h3_events(H3Events, Data1);
process_quic_event({stream_writable, StreamId}, #h3_data{held = Held} = Data) ->
    case Held of
        #{StreamId := Box} -> pump(StreamId, Box, Data);
        #{} -> Data
    end;
process_quic_event({stop_sending, StreamId, _ErrorCode}, Data) ->
    drop_held(StreamId, Data);
process_quic_event(connection_closed, Data) ->
    fail_all_requests(Data, connection_closed),
    notify_pool_error(Data, connection_closed),
    exit(normal);
process_quic_event(_Event, Data) ->
    Data.

-spec process_quic_events([nquic_protocol:event()], #h3_data{}) -> #h3_data{}.
process_quic_events([], Data) ->
    Data;
process_quic_events([Event | Rest], Data) ->
    Data1 = process_quic_event(Event, Data),
    process_quic_events(Rest, Data1).

-spec recv_stream_data(nhttp_lib:stream_id(), binary(), nhttp_h3:fin(), #h3_data{}) ->
    #h3_data{}.
recv_stream_data(StreamId, Bin, Fin, #h3_data{ctx = Ctx, h3_conn = H3Conn} = Data) ->
    case nhttp_h3:recv(H3Conn, StreamId, Bin, Fin) of
        {ok, H3Events, H3Conn1, Actions} ->
            WasIgnored = nhttp_h3:stream_ignored(H3Conn, StreamId),
            Ctx1 = nhttpc_h3:stop_if_ignored(Ctx, StreamId, WasIgnored, H3Conn1),
            run_codec_actions(Actions, H3Events, Data#h3_data{ctx = Ctx1, h3_conn = H3Conn1});
        {error, {connection_error, Code, _Msg}} ->
            close_on_connection_error(Code, Data);
        {error, {stream_error, SId, Code, _Msg}} ->
            fail_stream(SId, Code, Data)
    end.

-spec run_codec_actions([nhttp_h3:action()], [nhttp_h3:event()], #h3_data{}) -> #h3_data{}.
run_codec_actions(Actions, H3Events, Data) ->
    process_h3_events(H3Events, send_actions(Actions, Data)).

-spec fail_stream(nhttp_lib:stream_id(), nhttp_h3:h3_error_code(), #h3_data{}) -> #h3_data{}.
fail_stream(StreamId, Code, Data) ->
    Data1 = reset_stream_with_code(StreamId, Code, Data),
    case find_request_by_stream(StreamId, Data1) of
        {ok, Ref, ReqSt} ->
            send_response(
                ReqSt, {error, {http3_error, {stream_error, Code}}}, Data1#h3_data.self
            ),
            complete_request(Ref, StreamId, Data1);
        error ->
            Data1
    end.

-doc """
Close the connection on an HTTP/3 connection error: fail every request,
send CONNECTION_CLOSE with the application error code, and exit.
""".
-spec close_on_connection_error(nhttp_h3:h3_error_code(), #h3_data{}) -> no_return().
close_on_connection_error(Code, #h3_data{ctx = Ctx} = Data) ->
    fail_all_requests(Data, {http3_error, {connection_error, Code}}),
    ok = nquic_lib:shutdown(Ctx, nhttpc_h3:h3_error_to_code(Code), <<>>),
    exit({error, {h3_connection_error, Code}}).

%%%-----------------------------------------------------------------------------
%% H3 EVENT PROCESSING
%%%-----------------------------------------------------------------------------
-spec process_h3_event(nhttp_h3:event(), #h3_data{}) -> #h3_data{}.
process_h3_event({response, StreamId, Response, EndStream}, Data0) ->
    #{status := Status, headers := Headers} = Response,
    Data = observe_alt_svc(Status, Headers, Data0),
    case find_request_by_stream(StreamId, Data) of
        {ok, Ref, ReqSt} ->
            case header_limit_breach(Response, ReqSt) of
                {breach, Detail} ->
                    abort_stream(
                        Ref,
                        StreamId,
                        ReqSt,
                        nhttpc_error:protocol_error(http3, Detail),
                        Data
                    );
                ok ->
                    deliver_response_headers(Ref, StreamId, ReqSt, Response, EndStream, Data)
            end;
        error ->
            Data
    end;
process_h3_event({data, StreamId, BodyData, EndStream}, Data) ->
    case find_request_by_stream(StreamId, Data) of
        {ok, Ref, ReqSt} ->
            NewBodySize = ReqSt#request_st.body_size + byte_size(BodyData),
            #request_st{max_response_size = MaxSize} = ReqSt,
            case NewBodySize > MaxSize of
                true ->
                    abort_stream(
                        Ref,
                        StreamId,
                        ReqSt,
                        nhttp_error:response_too_large(NewBodySize, MaxSize),
                        Data
                    );
                false ->
                    deliver_body_chunk(
                        Ref, StreamId, ReqSt, BodyData, NewBodySize, EndStream, Data
                    )
            end;
        error ->
            Data
    end;
process_h3_event({trailers, StreamId, Trailers}, Data) ->
    case find_request_by_stream(StreamId, Data) of
        {ok, Ref, #request_st{stream_mode = true} = ReqSt} ->
            ok = stream_event(ReqSt, {trailers, Trailers}, Data#h3_data.self),
            end_stream_on_fin(fin, Ref, StreamId, ReqSt, Data);
        {ok, Ref, ReqSt} ->
            Body = iolist_to_binary(lists:reverse(ReqSt#request_st.body_acc)),
            Response = ReqSt#request_st.response,
            send_response(
                ReqSt,
                {ok, Response#{body => Body, trailers => Trailers}},
                Data#h3_data.self
            ),
            complete_request(Ref, StreamId, Data);
        error ->
            Data
    end;
process_h3_event({stream_reset, StreamId, ErrorCode}, Data0) ->
    Data = stop_held_body(StreamId, Data0),
    case find_request_by_stream(StreamId, Data) of
        {ok, Ref, ReqSt} ->
            send_response(
                ReqSt,
                {error, {http3_error, {stream_reset, ErrorCode}}},
                Data#h3_data.self
            ),
            complete_request(Ref, StreamId, Data);
        error ->
            Data
    end;
process_h3_event({goaway, _LastStreamId, _ErrorCode, _Reason}, Data) ->
    notify_pool_draining(Data),
    Data#h3_data{goaway_received = true};
process_h3_event({settings, _Settings}, Data) ->
    Data#h3_data{settings_received = true};
process_h3_event(_Event, Data) ->
    Data.

-spec process_h3_events([nhttp_h3:event()], #h3_data{}) -> #h3_data{}.
process_h3_events([], Data) ->
    Data;
process_h3_events([Event | Rest], Data) ->
    NewData = process_h3_event(Event, Data),
    process_h3_events(Rest, NewData).

%%%-----------------------------------------------------------------------------
%% STATE TRANSITIONS
%%%-----------------------------------------------------------------------------
-spec maybe_state_transition(#h3_data{}, ready | draining) -> no_return().
maybe_state_transition(Data, ready) ->
    maybe_state_transition_ready(Data);
maybe_state_transition(Data, draining) ->
    maybe_state_transition_draining(Data).

-spec maybe_state_transition_draining(#h3_data{}) -> no_return().
maybe_state_transition_draining(Data) ->
    case has_pending_requests(Data) of
        false -> exit(normal);
        true -> draining_loop(Data)
    end.

-spec maybe_state_transition_ready(#h3_data{}) -> no_return().
maybe_state_transition_ready(#h3_data{goaway_received = true} = Data) ->
    maybe_state_transition_draining(Data);
maybe_state_transition_ready(Data) ->
    case has_pending_requests(Data) of
        false ->
            Data1 = start_idle_checker(touch_activity(Data)),
            ready_loop(Data1);
        true ->
            ready_loop(Data)
    end.

%%%-----------------------------------------------------------------------------
%% HELPER FUNCTIONS
%%%-----------------------------------------------------------------------------
-doc """
End a stream that the client refuses to finish reading. The caller gets
the reason, the peer gets a `H3_REQUEST_CANCELLED` reset, and the request
gives its stream slot back.
""".
-spec abort_stream(
    reference(),
    nhttp_lib:stream_id(),
    #request_st{},
    {error, nhttpc_error:any_reason()},
    #h3_data{}
) -> #h3_data{}.
abort_stream(Ref, StreamId, ReqSt, Error, Data) ->
    send_response(ReqSt, Error, Data#h3_data.self),
    complete_request(Ref, StreamId, reset_request_stream(StreamId, Data)).

-spec bool_to_fin(boolean()) -> nhttp_h3:fin().
bool_to_fin(true) -> fin;
bool_to_fin(false) -> nofin.

-spec close_ctx(nquic:ctx() | undefined) -> ok.
close_ctx(undefined) ->
    ok;
close_ctx(Ctx) ->
    _ = nquic_lib:close(Ctx),
    ok.

-spec complete_request(reference(), nhttp_lib:stream_id() | undefined, #h3_data{}) ->
    #h3_data{}.
complete_request(Ref, undefined, #h3_data{requests = Requests} = Data) ->
    ok = release_stream_slot(Data),
    Data#h3_data{requests = maps:remove(Ref, Requests)};
complete_request(
    Ref, StreamId, #h3_data{requests = Requests, stream_index = StreamIndex} = Data
) ->
    Data1 = release_slot_or_hand_to_body(StreamId, Data#h3_data{
        requests = maps:remove(Ref, Requests),
        stream_index = maps:remove(StreamId, StreamIndex)
    }),
    end_shared_request(StreamId, Data1).

-doc """
Give the stream slot of an ended request back, unless its body still
sends (RFC 9114 Section 4.1.2). The stream is then open, and the peer
counts it against MAX_STREAMS, so the held body takes the slot and
`drop_held/2` gives it back when the body ends or the stream is reset.
""".
-spec release_slot_or_hand_to_body(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
release_slot_or_hand_to_body(StreamId, #h3_data{held = Held} = Data) ->
    case Held of
        #{StreamId := Box} ->
            Data#h3_data{held = Held#{StreamId := Box#held{slot = true}}};
        #{} ->
            ok = release_stream_slot(Data),
            Data
    end.

-spec deliver_body_chunk(
    reference(),
    nhttp_lib:stream_id(),
    #request_st{},
    binary(),
    non_neg_integer(),
    nhttp_h3:fin(),
    #h3_data{}
) -> #h3_data{}.
deliver_body_chunk(Ref, StreamId, #request_st{stream_mode = true} = ReqSt, Chunk, Size, Fin, Data) ->
    ok = stream_data(ReqSt, Chunk, Data#h3_data.self),
    end_stream_on_fin(Fin, Ref, StreamId, ReqSt#request_st{body_size = Size}, Data);
deliver_body_chunk(Ref, StreamId, ReqSt, BodyData, _BodySize, fin, Data) ->
    Body = iolist_to_binary(lists:reverse([BodyData | ReqSt#request_st.body_acc])),
    Response = ReqSt#request_st.response,
    send_response(ReqSt, {ok, Response#{body => Body}}, Data#h3_data.self),
    complete_request(Ref, StreamId, Data);
deliver_body_chunk(Ref, _StreamId, ReqSt, BodyData, BodySize, nofin, Data) ->
    NewReqSt = ReqSt#request_st{
        body_acc = [BodyData | ReqSt#request_st.body_acc],
        body_size = BodySize
    },
    update_request(Ref, NewReqSt, Data).

-spec deliver_response_headers(
    reference(),
    nhttp_lib:stream_id(),
    #request_st{},
    nhttp_lib:response(),
    nhttp_h3:fin(),
    #h3_data{}
) -> #h3_data{}.
deliver_response_headers(
    Ref, StreamId, #request_st{stream_mode = true} = ReqSt, Response, Fin, Data
) ->
    #{status := Status, headers := Headers} = Response,
    ok = stream_event(ReqSt, {headers, Status, Headers}, Data#h3_data.self),
    end_stream_on_fin(Fin, Ref, StreamId, ReqSt#request_st{response = Response}, Data);
deliver_response_headers(Ref, StreamId, ReqSt, Response, fin, Data) ->
    send_response(ReqSt, {ok, Response#{body => <<>>}}, Data#h3_data.self),
    complete_request(Ref, StreamId, Data);
deliver_response_headers(Ref, _StreamId, ReqSt, Response, nofin, Data) ->
    update_request(Ref, ReqSt#request_st{response = Response}, Data).

-spec fail_all_requests(#h3_data{}, term()) -> ok.
fail_all_requests(#h3_data{self = Self, requests = Requests}, Reason) ->
    maps:foreach(
        fun(_Ref, ReqSt) ->
            send_response(ReqSt, {error, Reason}, Self)
        end,
        Requests
    ),
    ok.

-spec find_request_by_stream(nhttp_lib:stream_id(), #h3_data{}) ->
    {ok, reference(), #request_st{}} | error.
find_request_by_stream(
    StreamId, #h3_data{stream_index = StreamIndex, requests = Requests}
) ->
    case maps:get(StreamId, StreamIndex, undefined) of
        undefined ->
            error;
        Ref ->
            case maps:get(Ref, Requests, undefined) of
                undefined -> error;
                ReqSt -> {ok, Ref, ReqSt}
            end
    end.

-doc """
Whether a request is open, or a request stream still sends a body after
its response ended.
""".
-spec has_pending_requests(#h3_data{}) -> boolean().
has_pending_requests(#h3_data{requests = Requests, held = Held}) ->
    map_size(Requests) > 0 orelse has_held_body(maps:iterator(Held)).

-spec header_count_breach(nhttp_lib:headers(), pos_integer() | infinity) ->
    ok | {breach, too_many_headers}.
header_count_breach(_Headers, infinity) ->
    ok;
header_count_breach(Headers, MaxCount) when length(Headers) > MaxCount ->
    {breach, too_many_headers};
header_count_breach(_Headers, _MaxCount) ->
    ok.

-doc """
Whether the response header block is over either of the caller's header
limits. HTTP/1.1 reports the same two reasons for the same two limits, so
a caller cannot tell the protocols apart from the error alone.
""".
-spec header_limit_breach(nhttp_lib:response(), #request_st{}) ->
    ok | {breach, header_too_large | too_many_headers}.
header_limit_breach(Response, ReqSt) ->
    #request_st{max_header_size = MaxSize, max_headers_count = MaxCount} = ReqSt,
    Headers = maps:get(headers, Response, []),
    case header_count_breach(Headers, MaxCount) of
        ok -> header_size_breach(Headers, MaxSize);
        {breach, _} = Breach -> Breach
    end.

-spec header_size_breach(nhttp_lib:headers(), pos_integer() | infinity) ->
    ok | {breach, header_too_large}.
header_size_breach(_Headers, infinity) ->
    ok;
header_size_breach(Headers, MaxSize) ->
    Size = lists:foldl(
        fun({Name, Value}, Acc) -> Acc + byte_size(Name) + byte_size(Value) end,
        0,
        Headers
    ),
    case Size > MaxSize of
        true -> {breach, header_too_large};
        false -> ok
    end.

-spec make_request_st(
    reference(),
    pid(),
    nhttp_lib:request(),
    nhttp_lib:stream_id(),
    integer() | infinity,
    nhttpc_conn:send_opts()
) ->
    #request_st{}.
make_request_st(StreamRef, CallerPid, Request, StreamId, Deadline, Opts) ->
    #request_st{
        stream_ref = StreamRef,
        caller_pid = CallerPid,
        request = Request,
        stream_id = StreamId,
        deadline = Deadline,
        max_response_size = maps:get(max_response_size, Opts, ?DEFAULT_MAX_RESPONSE_SIZE),
        max_header_size = maps:get(max_header_size, Opts, ?DEFAULT_MAX_HEADER_SIZE),
        max_headers_count = maps:get(max_headers_count, Opts, ?DEFAULT_MAX_HEADERS_COUNT),
        stream_mode = is_map_key(stream, Opts)
    }.

-doc """
Answer a send that never became a registered request. The pool reserved a
live stream slot for it before the message left the caller, and
`complete_request/3` never runs for a request that was never registered,
so the slot has to go back here.
""".
-spec reject_send(reference(), pid(), nhttpc_error:any_reason(), #h3_data{}) -> ok.
reject_send(StreamRef, CallerPid, Reason, #h3_data{self = Self} = Data) ->
    CallerPid ! {nhttpc_error, Self, StreamRef, Reason},
    release_stream_slot(Data).

-doc """
Cancel one request stream in both directions with H3_REQUEST_CANCELLED
(RFC 9114 Section 4.1.1): RESET_STREAM ends the request, STOP_SENDING
asks the server to stop the response. Both calls flush, so each keeps the
context it produced: dropping one replays a packet number the peer
already saw.
""".
-spec reset_request_stream(nhttp_lib:stream_id(), #h3_data{}) -> #h3_data{}.
reset_request_stream(StreamId, Data) ->
    #h3_data{ctx = Ctx} = Data1 = reset_stream_with_code(StreamId, h3_request_cancelled, Data),
    Data1#h3_data{ctx = nhttpc_h3:stop_stream_read(Ctx, StreamId, h3_request_cancelled)}.

-doc """
Reset the send side of `StreamId` with `Code`. A uni stream of the server
has no send side, so its read is aborted with the same code instead. The frames
that the stream holds are dropped.
""".
-spec reset_stream_with_code(nhttp_lib:stream_id(), nhttp_h3:h3_error_code(), #h3_data{}) ->
    #h3_data{}.
reset_stream_with_code(StreamId, Code, Data0) ->
    #h3_data{ctx = Ctx} = Data = drop_held(StreamId, Data0),
    case nquic_lib:reset_stream(Ctx, StreamId, nhttpc_h3:h3_error_to_code(Code)) of
        {ok, Ctx1} ->
            Data#h3_data{ctx = Ctx1};
        {error, stream_state_error} ->
            Data#h3_data{ctx = nhttpc_h3:stop_stream_read(Ctx, StreamId, Code)};
        {error, unknown_stream} ->
            Data
    end.

-spec send_response(
    #request_st{}, {ok, nhttp_lib:response()} | {error, nhttpc_error:any_reason()}, pid()
) -> ok.
send_response(#request_st{stream_mode = true} = ReqSt, {error, Reason}, Self) ->
    {error, Public} = nhttpc_error:wrap(Reason),
    last_stream_event(ReqSt, {error, Public}, Self);
send_response(
    #request_st{stream_ref = StreamRef, caller_pid = CallerPid}, {ok, _} = Result, Self
) ->
    CallerPid ! {nhttpc_response, Self, StreamRef, Result},
    ok;
send_response(
    #request_st{stream_ref = StreamRef, caller_pid = CallerPid}, {error, Reason}, Self
) ->
    CallerPid ! {nhttpc_error, Self, StreamRef, Reason},
    ok.

-spec touch_activity(#h3_data{}) -> #h3_data{}.
touch_activity(Data) ->
    Data#h3_data{last_activity = erlang:monotonic_time(millisecond)}.

-spec update_request(reference(), #request_st{}, #h3_data{}) -> #h3_data{}.
update_request(Ref, ReqSt, #h3_data{requests = Requests} = Data) ->
    Data#h3_data{requests = Requests#{Ref => ReqSt}}.

%%%-----------------------------------------------------------------------------
%% CANCEL HANDLING
%%%-----------------------------------------------------------------------------
-spec ack_cancel(pid(), reference()) -> ok.
ack_cancel(From, Ref) ->
    From ! {'$nhttpc_cancel_ack', Ref},
    ok.

-spec do_cancel(reference(), fun((ok | {error, not_found}) -> any()), #h3_data{}) -> #h3_data{}.
do_cancel(Ref, AckFun, #h3_data{requests = Requests} = Data) ->
    case maps:get(Ref, Requests, undefined) of
        undefined ->
            AckFun({error, not_found}),
            Data;
        #request_st{stream_id = StreamId} ->
            Data1 = complete_request(Ref, StreamId, reset_cancelled_stream(StreamId, Data)),
            AckFun(ok),
            Data1
    end.

-spec handle_cancel_request(reference(), {pid(), reference()}, #h3_data{}) ->
    #h3_data{}.
handle_cancel_request(Ref, From, Data) ->
    do_cancel(Ref, fun(Result) -> reply(From, Result) end, Data).

-spec handle_unified_cancel(reference(), pid(), #h3_data{}) -> #h3_data{}.
handle_unified_cancel(Ref, From, Data) ->
    Ack = fun(_Result) -> ack_cancel(From, Ref) end,
    do_cancel(Ref, Ack, Data).

-spec reset_cancelled_stream(nhttp_lib:stream_id() | undefined, #h3_data{}) -> #h3_data{}.
reset_cancelled_stream(undefined, Data) ->
    Data;
reset_cancelled_stream(StreamId, Data) ->
    reset_request_stream(StreamId, Data).

%%%-----------------------------------------------------------------------------
%% IDLE TIMEOUT HANDLING
%%%-----------------------------------------------------------------------------
-spec handle_check_idle_ready(#h3_data{}) -> no_return().
handle_check_idle_ready(
    #h3_data{
        last_activity = LastActivity,
        idle_timeout = IdleTimeout,
        self = Self
    } = Data
) ->
    Now = erlang:monotonic_time(millisecond),
    Elapsed = Now - LastActivity,
    case Elapsed >= IdleTimeout of
        true ->
            emit_idle_timeout(Data),
            notify_pool_idle_close(Data),
            exit(normal);
        false ->
            CheckInterval = idle_check_interval(IdleTimeout),
            TimerRef = erlang:send_after(CheckInterval, Self, check_idle),
            ready_loop(Data#h3_data{idle_check_timer_ref = TimerRef})
    end.

%%%-----------------------------------------------------------------------------
%% IDLE TIMER MANAGEMENT
%%%-----------------------------------------------------------------------------
-spec idle_check_interval(timeout()) -> pos_integer().
idle_check_interval(Timeout) when is_integer(Timeout) ->
    min(30000, max(5000, Timeout div 2));
idle_check_interval(_) ->
    30000.

-spec start_idle_checker(#h3_data{}) -> #h3_data{}.
start_idle_checker(#h3_data{idle_timeout = infinity} = Data) ->
    Data;
start_idle_checker(#h3_data{idle_check_timer_ref = Ref} = Data) when Ref =/= undefined ->
    Data;
start_idle_checker(#h3_data{self = Self, idle_timeout = IdleTimeout} = Data) ->
    CheckInterval = idle_check_interval(IdleTimeout),
    TimerRef = erlang:send_after(CheckInterval, Self, check_idle),
    Data#h3_data{idle_check_timer_ref = TimerRef}.

%%%-----------------------------------------------------------------------------
%% REQUEST TIMEOUT CHECKER
%%%-----------------------------------------------------------------------------
-doc """
Answer one request that reached the connection's own deadline. The
request left `requests` before this runs, so `complete_request/3` never
sees it and the stream slot has to come back here.
""".
-spec expire_request({reference(), #request_st{}}, #h3_data{}) -> #h3_data{}.
expire_request({_Ref, #request_st{stream_id = StreamId} = ReqSt}, Data) ->
    send_response(
        ReqSt,
        nhttp_error:request_timeout(Data#h3_data.request_timeout),
        Data#h3_data.self
    ),
    ok = release_stream_slot(Data),
    Data1 = reset_cancelled_stream(StreamId, Data),
    Data2 = Data1#h3_data{stream_index = maps:remove(StreamId, Data1#h3_data.stream_index)},
    end_shared_request(StreamId, Data2).

-spec handle_check_request_timeouts(#h3_data{}) -> #h3_data{}.
handle_check_request_timeouts(#h3_data{requests = Requests} = Data) ->
    Now = erlang:monotonic_time(millisecond),
    {Expired, Active} = maps:fold(
        fun(Ref, #request_st{deadline = Deadline} = ReqSt, {ExpAcc, ActAcc}) ->
            case is_integer(Deadline) andalso Now >= Deadline of
                true ->
                    {[{Ref, ReqSt} | ExpAcc], ActAcc};
                false ->
                    {ExpAcc, ActAcc#{Ref => ReqSt}}
            end
        end,
        {[], #{}},
        Requests
    ),
    Data1 = lists:foldl(fun expire_request/2, Data#h3_data{requests = Active}, Expired),
    Data2 = expire_held(Now, Data1),
    case has_pending_requests(Data2) of
        false ->
            stop_request_timeout_checker(Data2);
        true ->
            TimerRef = erlang:send_after(
                ?REQUEST_TIMEOUT_CHECK_INTERVAL, Data2#h3_data.self, check_request_timeouts
            ),
            Data2#h3_data{request_timeout_check_ref = TimerRef}
    end.

-spec start_request_timeout_checker(#h3_data{}) -> #h3_data{}.
start_request_timeout_checker(#h3_data{request_timeout_check_ref = Ref} = Data) when
    Ref =/= undefined
->
    Data;
start_request_timeout_checker(Data) ->
    TimerRef = erlang:send_after(
        ?REQUEST_TIMEOUT_CHECK_INTERVAL, Data#h3_data.self, check_request_timeouts
    ),
    Data#h3_data{request_timeout_check_ref = TimerRef}.

-spec stop_request_timeout_checker(#h3_data{}) -> #h3_data{}.
stop_request_timeout_checker(#h3_data{request_timeout_check_ref = undefined} = Data) ->
    Data;
stop_request_timeout_checker(#h3_data{request_timeout_check_ref = Ref} = Data) ->
    _ = erlang:cancel_timer(Ref),
    Data#h3_data{request_timeout_check_ref = undefined}.

%%%-----------------------------------------------------------------------------
%% CONNECTION HELPERS
%%%-----------------------------------------------------------------------------
-spec normalize_host(binary() | string() | inet:ip_address()) -> binary().
normalize_host(Host) when is_binary(Host) -> Host;
normalize_host(Host) when is_list(Host) -> list_to_binary(Host);
normalize_host(Host) when is_tuple(Host) -> list_to_binary(inet:ntoa(Host)).

-spec peer(#h3_data{}) -> nhttp_lib:peer().
peer(#h3_data{ctx = Ctx}) ->
    #{addr := Addr, port := Port} = nquic_lib:ctx_peer(Ctx),
    {Addr, Port}.

-spec quic_idle_timeout(timeout()) -> timeout().
quic_idle_timeout(infinity) -> 60000;
quic_idle_timeout(Timeout) when is_integer(Timeout) -> Timeout.

%%%-----------------------------------------------------------------------------
%% POOL NOTIFICATIONS
%%%-----------------------------------------------------------------------------
-spec alt_svc_tracker(binary(), conn_opts()) -> off | nhttpc_alt_svc:tracker().
alt_svc_tracker(Host, #{alt_svc := true}) -> nhttpc_alt_svc:tracker(Host, quic);
alt_svc_tracker(_Host, #{}) -> off.

-doc """
The `Alt-Used` value of a connection that a pool opened for an
alternative, which `connect_port` marks (RFC 7838 Section 5).
""".
-spec alt_used(binary(), conn_opts()) -> binary() | none.
alt_used(Host, #{connect_port := ConnectPort}) -> nhttpc_alt_svc:alt_used(Host, ConnectPort);
alt_used(_Host, #{}) -> none.

-doc """
Read the `Alt-Svc` field of a response for a pool that discovers HTTP/3,
and tell the pool what changed before the caller sees the response. A
connection of any other pool pays one match.

A 421 response here ends QUIC for the pool (RFC 7838 Section 6), and
this connection drains. Its stream cap goes to zero first, so no
checkout lands here after the caller sees the 421, and the pool hears
of the failure before the drain, so the replacement it opens uses TCP.
""".
-spec observe_alt_svc(nhttp_lib:status(), nhttp_lib:headers(), #h3_data{}) -> #h3_data{}.
observe_alt_svc(_Status, _Headers, #h3_data{alt_svc = off} = Data) ->
    Data;
observe_alt_svc(Status, Headers, #h3_data{alt_svc = Tracker, pool_mgr = PoolMgr} = Data) ->
    case nhttpc_alt_svc:observe(Status, Headers, erlang:monotonic_time(millisecond), Tracker) of
        {quiet, Tracker1} ->
            Data#h3_data{alt_svc = Tracker1};
        {report, quic_failed, Tracker1} ->
            ok = nhttpc_pool:alt_svc(PoolMgr, quic_failed),
            ok = stop_admitting_streams(Data#h3_data.stream_slots),
            ok = notify_pool_draining(Data),
            Data#h3_data{alt_svc = Tracker1, goaway_received = true};
        {report, Event, Tracker1} ->
            ok = nhttpc_pool:alt_svc(PoolMgr, Event),
            Data#h3_data{alt_svc = Tracker1}
    end.

-doc """
Stop admitting streams and tell the pool, as a GOAWAY from the peer
does. The connection serves its requests in flight and exits `normal`.
""".
-spec start_retire(#h3_data{}) -> #h3_data{}.
start_retire(Data) ->
    ok = stop_admitting_streams(Data#h3_data.stream_slots),
    ok = notify_pool_draining(Data),
    Data#h3_data{goaway_received = true}.

-spec stop_admitting_streams(nhttpc_stream_slots:slots() | undefined) -> ok.
stop_admitting_streams(undefined) -> ok;
stop_admitting_streams(Slots) -> nhttpc_stream_slots:set_cap(Slots, 0).

-spec with_alt_used(nhttp_lib:headers(), binary() | none) -> nhttp_lib:headers().
with_alt_used(Headers, none) -> Headers;
with_alt_used(Headers, AltUsed) -> Headers ++ [{<<"alt-used">>, AltUsed}].

-spec notify_pool_draining(#h3_data{}) -> ok.
notify_pool_draining(#h3_data{pool_mgr = undefined}) ->
    ok;
notify_pool_draining(#h3_data{self = Self, pool_mgr = PoolMgr, conn_ets = ConnEts}) ->
    h3_ets_update_status(ConnEts, Self, draining),
    nhttpc_pool:connection_draining(PoolMgr, Self),
    ok.

-spec notify_pool_error(#h3_data{}, term()) -> ok.
notify_pool_error(#h3_data{pool_mgr = undefined}, _Reason) ->
    ok;
notify_pool_error(#h3_data{self = Self, pool_mgr = PoolMgr}, Reason) ->
    nhttpc_pool:connection_error(PoolMgr, Self, Reason),
    ok.

-spec notify_pool_released(#h3_data{}) -> ok.
notify_pool_released(#h3_data{pool_mgr = undefined}) ->
    ok;
notify_pool_released(#h3_data{self = Self, pool_mgr = PoolMgr}) ->
    nhttpc_pool:stream_released(PoolMgr, Self).

-spec notify_pool_idle_close(#h3_data{}) -> ok.
notify_pool_idle_close(#h3_data{pool_mgr = undefined}) ->
    ok;
notify_pool_idle_close(#h3_data{self = Self, pool_mgr = PoolMgr}) ->
    nhttpc_pool:connection_error(PoolMgr, Self, idle_timeout),
    ok.

-doc """
Report the connection as ready, with the cap already written. The
manager creates the array with a cap of zero and never writes it, so a
checkout can only succeed after this write. An HTTP/3 connection reports
no peer cap, so the value is the client-side ceiling.
""".
-spec notify_pool_ready(#h3_data{}) -> ok.
notify_pool_ready(#h3_data{pool_mgr = undefined}) ->
    ok;
notify_pool_ready(#h3_data{self = Self, pool_mgr = PoolMgr, stream_slots = Slots}) ->
    ok = write_stream_cap(Slots),
    nhttpc_pool:connection_ready(PoolMgr, Self, http3),
    ok.

-doc """
Write the stream cap and the credit sentinel. QUIC carries its own flow
control inside `nquic`, so the pool has no connection send window to
reserve against here. The sentinel keeps the fast path free of a branch
on protocol: a credit reservation subtracts from it and never rolls
back.
""".
-spec write_stream_cap(nhttpc_stream_slots:slots() | undefined) -> ok.
write_stream_cap(undefined) ->
    ok;
write_stream_cap(Slots) ->
    ok = nhttpc_stream_slots:set_credit(Slots, nhttpc_stream_slots:unbounded_credit()),
    nhttpc_stream_slots:set_cap(Slots, nhttpc_stream_slots:default_cap(http3)).

%%%-----------------------------------------------------------------------------
%% POOL SLOT AND STATUS HELPERS
%%%-----------------------------------------------------------------------------
-spec h3_ets_update_status(ets:tid() | undefined, pid(), atom()) -> ok.
h3_ets_update_status(undefined, _Self, _Status) ->
    ok;
h3_ets_update_status(ConnEts, Self, Status) ->
    try ets:update_element(ConnEts, Self, {3, Status}) of
        _ -> ok
    catch
        error:badarg -> ok
    end.

-doc "Give one live stream slot back to the pool when a stream ends.".
-spec release_stream_slot(#h3_data{}) -> ok.
release_stream_slot(#h3_data{stream_slots = undefined}) ->
    ok;
release_stream_slot(#h3_data{stream_slots = Slots}) ->
    nhttpc_stream_slots:release(Slots).

%%%-----------------------------------------------------------------------------
%% TELEMETRY
%%%-----------------------------------------------------------------------------
-spec emit_connect_error(#h3_data{}, term()) -> ok.
emit_connect_error(#h3_data{telemetry_config = false}, _Reason) ->
    ok;
emit_connect_error(
    #h3_data{
        telemetry_config = Config,
        telemetry_connect_start = StartTime,
        host = Host,
        port = Port
    },
    Reason
) ->
    nhttpc_telemetry:client_connect_error(Config, StartTime, #{
        host => Host, port => Port, reason => Reason
    }).

-spec emit_connect_stop(#h3_data{}) -> ok.
emit_connect_stop(#h3_data{telemetry_config = false}) ->
    ok;
emit_connect_stop(#h3_data{
    telemetry_config = Config,
    telemetry_connect_start = StartTime,
    host = Host,
    port = Port
}) ->
    nhttpc_telemetry:client_connect_stop(Config, StartTime, #{
        host => Host, port => Port, protocol => http3
    }).

-spec emit_idle_timeout(#h3_data{}) -> ok.
emit_idle_timeout(#h3_data{telemetry_config = false}) ->
    ok;
emit_idle_timeout(#h3_data{telemetry_config = Config, host = Host, port = Port}) ->
    nhttpc_telemetry:client_idle_timeout(Config, #{host => Host, port => Port}).

%%%-----------------------------------------------------------------------------
%% FORMAT STATUS HELPERS
%%%-----------------------------------------------------------------------------
-spec is_set(undefined | term()) -> boolean().
is_set(undefined) -> false;
is_set(_) -> true.

-spec sanitize_h3_data(#h3_data{}) -> map().
sanitize_h3_data(#h3_data{} = D) ->
    #{
        host => D#h3_data.host,
        port => D#h3_data.port,
        transport => udp,
        protocol => http3,
        ctx => is_set(D#h3_data.ctx),
        socket => is_set(D#h3_data.socket),
        h3_conn => is_set(D#h3_data.h3_conn),
        in_flight => map_size(D#h3_data.requests),
        held_sends => map_size(D#h3_data.held),
        goaway_received => D#h3_data.goaway_received,
        last_activity => D#h3_data.last_activity,
        idle_timeout => D#h3_data.idle_timeout,
        request_timeout => D#h3_data.request_timeout,
        connect_timeout => D#h3_data.connect_timeout,
        ready_waiters => length(D#h3_data.ready_waiters),
        conn_ets => is_set(D#h3_data.conn_ets),
        stream_slots => is_set(D#h3_data.stream_slots)
    }.
