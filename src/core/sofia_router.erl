-module(sofia_router).
-behaviour(gen_server).

%% API
-export([start_link/0, route/3, get_mailbox_len/1]).

%% gen_server callbacks
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(SERVER, ?MODULE).

-record(state, {}).

%% ===================================================================
%% API functions
%% ===================================================================

start_link() ->
    gen_server:start_link({local, ?SERVER}, ?MODULE, [], []).

%% @doc Safe mailbox length lookup for both local and remote BEAM Pids.
%% Returns {ok, Len} for a live process or undefined if dead/unreachable.
get_mailbox_len(Pid) when is_pid(Pid) ->
    case node(Pid) =:= node() of
        true ->
            case erlang:process_info(Pid, message_queue_len) of
                {message_queue_len, Len} -> {ok, Len};
                undefined -> undefined
            end;
        false ->
            case rpc:call(node(Pid), erlang, process_info, [Pid, message_queue_len], 1000) of
                {message_queue_len, Len} -> {ok, Len};
                _ -> undefined
            end
    end.

%% Dynamically route payload to a specific service instance using QoS-aware ranking and a routing function
route(ServiceType, Payload, RoutingKeyFun) ->
    case sofia_registry:discover_all(ServiceType) of
        [] ->
            {error, no_service_available};
        Pids ->
            MaxQueueLen = application:get_env(sofia, max_mailbox_size, 100),
            HealthyPids = lists:filter(fun(Pid) ->
                case get_mailbox_len(Pid) of
                    {ok, Len} when Len =< MaxQueueLen -> true;
                    _ -> false
                end
            end, Pids),
            %% Apply QoS sorting and filtering (based on breaker state, mailbox length, and O(1) EWMA latency)
            case sort_by_qos(ServiceType, HealthyPids) of
                [] ->
                    {error, overloaded};
                QoSSortedPids ->
                    %% Apply the dynamic routing criteria to choose a specific Pid from the sorted list
                    case RoutingKeyFun(Payload, QoSSortedPids) of
                        {ok, SelectedPid} ->
                            {ok, SelectedPid};
                        {error, Reason} ->
                            {error, {routing_failed, Reason}}
                    end
            end
    end.

%% ===================================================================
%% QoS Evaluation & Sorting
%% ===================================================================

sort_by_qos(ServiceType, Pids) ->
    LocalNode = node(),
    PidsWithMetrics = [
        begin
            Node = node(Pid),
            MailboxLen = case get_mailbox_len(Pid) of
                {ok, L} -> L;
                undefined -> 9999
            end,
            BreakerState = case Node =:= LocalNode of
                true ->
                    case sofia_breaker:get_state(ServiceType) of
                        {ok, State} -> State;
                        _ -> closed
                    end;
                false ->
                    case rpc:call(Node, sofia_breaker, get_state, [ServiceType], 1000) of
                        {ok, State} -> State;
                        _ -> closed
                    end
            end,
            AvgLatency = sofia_tracer:get_ewma_latency(ServiceType, Node),
            {Pid, BreakerState, MailboxLen, AvgLatency}
        end || Pid <- Pids
    ],
    %% Filter out any Pid where the node's circuit is open
    ActivePids = lists:filter(fun({_, State, _, _}) -> State =/= open end, PidsWithMetrics),
    %% Lexicographical sort by:
    %% 1. Breaker state value (closed < half_open)
    %% 2. Mailbox queue length (shorter is better)
    %% 3. EWMA execution latency (lower is better, O(1) ETS lookup)
    Sorted = lists:sort(fun({_, StateA, LenA, LatA}, {_, StateB, LenB, LatB}) ->
        ValA = {breaker_val(StateA), LenA, LatA},
        ValB = {breaker_val(StateB), LenB, LatB},
        ValA < ValB
    end, ActivePids),
    [Pid || {Pid, _, _, _} <- Sorted].

breaker_val(closed) -> 1;
breaker_val(half_open) -> 2;
breaker_val(open) -> 3.

%% ===================================================================
%% gen_server callbacks
%% ===================================================================

init([]) ->
    {ok, #state{}}.

handle_call(_Request, _From, State) ->
    {reply, {error, unknown_call}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.
