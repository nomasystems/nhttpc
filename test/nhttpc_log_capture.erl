-module(nhttpc_log_capture).

-moduledoc """
A `logger` handler that sends the reports of one event to a test. A case
attaches it, runs the code, and reads the reports.
""".

%%%-----------------------------------------------------------------------------
%%% EXPORTS
%%%-----------------------------------------------------------------------------
-export([
    attach/1,
    detach/0,
    log/2,
    reports/1
]).

%%%-----------------------------------------------------------------------------
%%% API
%%%-----------------------------------------------------------------------------

-doc "Send each warning report whose `event` is `Event` to the calling process.".
-spec attach(atom()) -> ok.
attach(Event) ->
    logger:add_handler(?MODULE, ?MODULE, #{
        level => warning, config => #{event => Event, test => self()}
    }).

-spec detach() -> ok.
detach() ->
    logger:remove_handler(?MODULE).

-doc "Wait for one report, then give every report that came.".
-spec reports(non_neg_integer()) -> [map()].
reports(WaitMs) ->
    receive
        {?MODULE, Report} -> [Report | reports(0)]
    after WaitMs -> []
    end.

-doc false.
-spec log(logger:log_event(), logger:handler_config()) -> ok.
log(#{level := Level, msg := {report, #{event := Event} = Report}}, #{
    config := #{event := Event, test := Test}
}) ->
    Test ! {?MODULE, Report#{level => Level}},
    ok;
log(_LogEvent, _Config) ->
    ok.
