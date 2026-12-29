%%%-------------------------------------------------------------------
%% @doc sofia top level supervisor.
%% @end
%%%-------------------------------------------------------------------

-module(sofia_sup).

-behaviour(supervisor).

-export([start_link/0]).

-export([init/1]).

-define(SERVER, ?MODULE).

start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, []).

%% sup_flags() = #{strategy => strategy(),         % optional
%%                 intensity => non_neg_integer(), % optional
%%                 period => pos_integer()}        % optional
%% child_spec() = #{id => child_id(),       % mandatory
%%                  start => mfargs(),      % mandatory
%%                  restart => restart(),   % optional
%%                  shutdown => shutdown(), % optional
%%                  type => worker(),       % optional
%%                  modules => modules()}   % optional
init([]) ->
    %% Create public ETS tables owned by the supervisor so they survive
    %% one_for_all worker restarts without losing cached state.
    ensure_ets_table(sofia_breakers_table, [named_table, public, set, {read_concurrency, true}]),
    ensure_ets_table(sofia_config_table, [named_table, public, set, {read_concurrency, true}]),
    ensure_ets_table(sofia_qos_ewma, [named_table, public, set,
                                      {read_concurrency, true},
                                      {write_concurrency, true}]),

    SupFlags = #{
        strategy => one_for_all,
        intensity => 3,
        period => 5
    },

    ChildSpecs = [
        #{
            id => sofia_registry,
            start => {sofia_registry, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_breaker,
            start => {sofia_breaker, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_config,
            start => {sofia_config, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_gateway,
            start => {sofia_gateway, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_router,
            start => {sofia_router, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_transformer,
            start => {sofia_transformer, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_saga,
            start => {sofia_saga, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_tracer,
            start => {sofia_tracer, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_rate_limiter,
            start => {sofia_rate_limiter, start_link, []},
            restart => permanent,
            type => worker
        },
        #{
            id => sofia_dlq,
            start => {sofia_dlq, start_link, []},
            restart => permanent,
            type => worker
        }
    ],
    {ok, {SupFlags, ChildSpecs}}.

%% internal functions
ensure_ets_table(Name, Opts) ->
    case ets:whereis(Name) of
        undefined -> ets:new(Name, Opts), ok;
        _ -> ok
    end.
