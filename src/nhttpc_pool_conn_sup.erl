-module(nhttpc_pool_conn_sup).

-moduledoc """
Pool connection supervisor.

A simple_one_for_one supervisor that manages client connection processes
for a single pool.
""".

-behaviour(supervisor).

-export([
    conn_module/1, start_connection/3, start_conn/2, start_link/1
]).

%% Supervisor callbacks
-export([init/1]).

%%%-----------------------------------------------------------------------------
%% API
%%%-----------------------------------------------------------------------------
-doc """
Connection module of the first connection of a pool with these options.
`nhttpc_h3_conn` when `versions` holds `http3`. A pool that also holds a
TCP version replaces a connection that fails its QUIC connect with an
`nhttpc_conn` connection.
""".
-spec conn_module(nhttpc:pool_opts()) -> nhttpc_conn | nhttpc_h3_conn.
conn_module(Opts) ->
    case lists:member(http3, nhttpc_opts:versions(Opts)) of
        true -> nhttpc_h3_conn;
        false -> nhttpc_conn
    end.

-doc "Start a new connection of `Module` under this supervisor.".
-spec start_connection(pid(), nhttpc_conn | nhttpc_h3_conn, map()) ->
    {ok, pid()} | {error, nhttpc_error:any_reason()}.
start_connection(Sup, Module, ConnOpts) ->
    supervisor:start_child(Sup, [Module, ConnOpts]).

-doc false.
-spec start_conn(nhttpc_conn | nhttpc_h3_conn, map()) ->
    {ok, pid()} | {error, nhttpc_error:any_reason()}.
start_conn(Module, ConnOpts) ->
    Module:start_link(ConnOpts).

-doc "Start the connection supervisor.".
-spec start_link(nhttpc_registry:tab()) -> {ok, pid()} | {error, nhttpc_error:any_reason()}.
start_link(Tab) ->
    supervisor:start_link(?MODULE, Tab).

%%%-----------------------------------------------------------------------------
%% SUPERVISOR CALLBACKS
%%%-----------------------------------------------------------------------------
-spec init(nhttpc_registry:tab()) ->
    {ok, {supervisor:sup_flags(), [supervisor:child_spec()]}}.
init(Tab) ->
    ok = nhttpc_registry:register_conn_sup(Tab, self()),

    SupFlags = #{
        strategy => simple_one_for_one,
        intensity => 10,
        period => 60
    },

    ChildSpec = #{
        id => connection,
        start => {?MODULE, start_conn, []},
        modules => [nhttpc_conn, nhttpc_h3_conn],
        type => worker,
        restart => temporary,
        shutdown => 5000
    },

    {ok, {SupFlags, [ChildSpec]}}.
