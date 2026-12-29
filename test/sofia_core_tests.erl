-module(sofia_core_tests).
-include_lib("eunit/include/eunit.hrl").

sofia_core_test_() ->
    {setup,
     fun setup/0,
     fun cleanup/1,
     [
      fun test_registry/0,
      fun test_breaker/0,
      fun test_config/0,
      fun test_contracts/0,
      fun test_tracer_sampling/0,
      fun test_tracer_ewma/0,
      fun test_supervisor_flags/0,
      fun test_dlq_pruning/0,
      fun test_dlq_query/0,
      fun test_rate_limiter_reset/0,
      fun test_supervisor_ets_preservation/0,
      fun test_breaker_single_half_open_probe/0
     ]}.





setup() ->
    case application:start(sasl) of
        ok -> ok;
        {error, {already_started, sasl}} -> ok
    end,
    {ok, Apps} = application:ensure_all_started(sofia),
    Apps.

cleanup(Apps) ->
    [application:stop(App) || App <- lists:reverse(Apps)],
    application:stop(sasl),
    ok.

test_registry() ->
    %% Verify discovery when no service is registered
    ?assertEqual({error, no_service_available}, sofia_registry:discover(my_dummy_service)),
    
    %% Register a dummy service Pid
    DummyPid = spawn(fun() -> receive {ping, From} -> From ! pong end end),
    ?assertEqual(ok, sofia_registry:register_service(my_dummy_service, DummyPid)),
    
    %% Verify discovery returns the registered Pid
    ?assertEqual({ok, DummyPid}, sofia_registry:discover(my_dummy_service)),
    ?assertEqual([DummyPid], sofia_registry:discover_all(my_dummy_service)),
    
    %% Deregister service
    ?assertEqual(ok, sofia_registry:deregister_service(my_dummy_service, DummyPid)),
    ?assertEqual({error, no_service_available}, sofia_registry:discover(my_dummy_service)),
    
    %% Test metadata registration and discovery
    Metadata1 = #{<<"region">> => <<"us-east">>, <<"version">> => <<"1.0.0">>},
    Metadata2 = #{<<"region">> => <<"us-west">>, <<"version">> => <<"1.0.0">>},
    
    Pid1 = spawn(fun L() -> receive _ -> L() end end),
    Pid2 = spawn(fun L() -> receive _ -> L() end end),
    
    ?assertEqual(ok, sofia_registry:register_service(meta_service, Pid1, #{}, Metadata1)),
    ?assertEqual(ok, sofia_registry:register_service(meta_service, Pid2, #{}, Metadata2)),
    
    %% Query by metadata
    ?assertEqual({ok, Pid1}, sofia_registry:discover_by_metadata(meta_service, #{<<"region">> => <<"us-east">>})),
    ?assertEqual({ok, Pid2}, sofia_registry:discover_by_metadata(meta_service, #{<<"region">> => <<"us-west">>})),
    ?assertEqual({ok, Pid1}, sofia_registry:discover_by_metadata(meta_service, #{<<"version">> => <<"1.0.0">>, <<"region">> => <<"us-east">>})),
    
    %% No matching metadata
    ?assertEqual({error, no_service_available}, sofia_registry:discover_by_metadata(meta_service, #{<<"region">> => <<"eu-central">>})),
    
    %% Test self-healing auto-deregistration on process DOWN
    exit(Pid1, kill),
    timer:sleep(50), %% allow monitor DOWN message to be processed
    
    ?assertEqual({error, no_service_available}, sofia_registry:discover_by_metadata(meta_service, #{<<"region">> => <<"us-east">>})),
    %% Pid2 should still be discoverable
    ?assertEqual({ok, Pid2}, sofia_registry:discover_by_metadata(meta_service, #{<<"region">> => <<"us-west">>})),
    
    %% Cleanup Pid2
    ok = sofia_registry:deregister_service(meta_service, Pid2),
    exit(Pid2, kill).

test_breaker() ->
    Service = test_service,
    %% Default state is closed
    ?assertEqual({ok, closed}, sofia_breaker:get_state(Service)),
    
    %% Successful calls go through and keep breaker closed
    SuccessFun = fun() -> {ok, success_data} end,
    ?assertEqual({ok, success_data}, sofia_breaker:call(Service, SuccessFun)),
    ?assertEqual({ok, closed}, sofia_breaker:get_state(Service)),
    
    %% Failed calls increment failure count
    FailedFun = fun() -> {error, simulated_failure} end,
    ?assertEqual({error, simulated_failure}, sofia_breaker:call(Service, FailedFun, #{max_failures => 2})),
    ?assertEqual({ok, closed}, sofia_breaker:get_state(Service)),
    
    %% Second failure should trip the breaker to open
    ?assertEqual({error, simulated_failure}, sofia_breaker:call(Service, FailedFun, #{max_failures => 2})),
    ?assertEqual({ok, open}, sofia_breaker:get_state(Service)),
    
    %% Subsequent calls should fail immediately with circuit_open
    ?assertEqual({error, circuit_open}, sofia_breaker:call(Service, SuccessFun, #{max_failures => 2})),
    
    %% Reset the breaker manually
    ?assertEqual(ok, sofia_breaker:reset(Service)),
    ?assertEqual({ok, closed}, sofia_breaker:get_state(Service)),
    ?assertEqual({ok, success_data}, sofia_breaker:call(Service, SuccessFun)).

test_config() ->
    %% Unset key returns default
    ?assertEqual(undefined, sofia_config:get(non_existent_key)),
    ?assertEqual(my_default, sofia_config:get(non_existent_key, my_default)),
    
    %% Setting key updates it locally
    ?assertEqual(ok, sofia_config:set(my_key, "some_value")),
    ?assertEqual("some_value", sofia_config:get(my_key)),
    
    %% Setting key with explicit timeout parameter
    ?assertEqual(ok, sofia_config:set(my_timeout_key, "timeout_value", 2000)),
    ?assertEqual("timeout_value", sofia_config:get(my_timeout_key)),

    
    %% Local updates via set_local work
    ?assertEqual(ok, sofia_config:set_local(my_key2, 42)),
    ?assertEqual(42, sofia_config:get(my_key2)),
    
    %% Test LWW behavior
    %% 1. Initial write
    ?assertEqual(ok, sofia_config:set_local(lww_key, "val1", 100, node_a)),
    ?assertEqual("val1", sofia_config:get(lww_key)),
    
    %% 2. Stale write (smaller timestamp) should be ignored
    ?assertEqual(ok, sofia_config:set_local(lww_key, "val2", 50, node_b)),
    ?assertEqual("val1", sofia_config:get(lww_key)),
    
    %% 3. Future write (larger timestamp) should overwrite
    ?assertEqual(ok, sofia_config:set_local(lww_key, "val3", 150, node_c)),
    ?assertEqual("val3", sofia_config:get(lww_key)),
    
    %% 4. Equal timestamp: Node name tie-breaker (node_z > node_c alphabetically)
    ?assertEqual(ok, sofia_config:set_local(lww_key, "val4", 150, node_a)), %% smaller node name, ignored
    ?assertEqual("val3", sofia_config:get(lww_key)),
    ?assertEqual(ok, sofia_config:set_local(lww_key, "val5", 150, node_z)), %% larger node name, overwrites
    ?assertEqual("val5", sofia_config:get(lww_key)).

test_contracts() ->
    Contract = #{
        methods => #{
            add => #{
                input_schema => #{
                    a => integer,
                    b => integer
                }
            }
        }
    },
    
    MockPid = spawn(fun L() ->
        receive
            {'$gen_call', From, {add, Payload}} ->
                A = maps:get(a, Payload),
                B = maps:get(b, Payload),
                gen_server:reply(From, {ok, A + B}),
                L();
            stop -> ok
        end
    end),
    
    ok = sofia_registry:register_service(contract_calc_service, MockPid, Contract),
    
    timer:sleep(50),
    
    %% Verify contract retrieval
    ?assertEqual({ok, Contract}, sofia_registry:get_contract(contract_calc_service)),
    
    %% Call service with valid request
    ?assertEqual({ok, 15}, sofia_client_stub:call_service(contract_calc_service, {add, #{a => 5, b => 10}})),
    
    %% Call service with missing parameter
    ?assertEqual({error, {contract_validation_failed, {missing_parameter, b}}},
                 sofia_client_stub:call_service(contract_calc_service, {add, #{a => 5}})),
                 
    %% Call service with type mismatch
    ?assertEqual({error, {contract_validation_failed, {type_mismatch, b, integer, <<"not_int">>}}},
                 sofia_client_stub:call_service(contract_calc_service, {add, #{a => 5, b => <<"not_int">>}})),
                 
    %% Clean up
    MockPid ! stop,
    ok = sofia_registry:deregister_service(contract_calc_service, MockPid).

test_tracer_sampling() ->
    ok = sofia_tracer:clear(),
    
    %% Verify default metrics and sampling rate (> 0.9 when low traffic/low memory)
    {ok, Metrics1} = sofia_tracer:get_metrics(),
    ?assertEqual(1000.0, maps:get(r_target, Metrics1)),
    {ok, Sigma1} = sofia_tracer:get_sampling_rate(),
    ?assert(Sigma1 > 0.9),
    
    %% Start span under normal conditions
    TraceId = sofia_tracer:generate_id(),
    ?assertMatch({ok, _}, sofia_tracer:start_span(TraceId, test_sampling_span, undefined)),
    ?assert(mnesia:table_info(span, size) >= 1),
    
    %% Set memory max very low (10 bytes, below current Mnesia size) to force sigma to 0
    ok = sofia_tracer:set_max_memory(10.0),
    ?assertEqual({ok, 0.0}, sofia_tracer:get_sampling_rate()),

    
    %% Restore max memory and verify sampling rate returns
    ok = sofia_tracer:set_max_memory(100000000.0),
    {ok, Sigma2} = sofia_tracer:get_sampling_rate(),
    ?assert(Sigma2 > 0.9),
    
    %% Set target rate
    ok = sofia_tracer:set_target_rate(500.0),
    {ok, Metrics2} = sofia_tracer:get_metrics(),
    ?assertEqual(500.0, maps:get(r_target, Metrics2)),
    
    ok = sofia_tracer:clear(),
    ?assertEqual(0, mnesia:table_info(span, size)).

test_supervisor_flags() ->
    {ok, {SupFlags, ChildSpecs}} = sofia_sup:init([]),
    ?assertMatch(#{strategy := one_for_all, intensity := 3, period := 5}, SupFlags),
    ?assertEqual(10, length(ChildSpecs)).

test_dlq_pruning() ->
    ok = sofia_dlq:purge(),
    
    %% Enqueue 5 test records
    sofia_dlq:enqueue(service_a, reason1, <<"payload1">>, <<"client1">>),
    sofia_dlq:enqueue(service_a, reason2, <<"payload2">>, <<"client1">>),
    sofia_dlq:enqueue(service_b, reason3, <<"payload3">>, <<"client2">>),
    sofia_dlq:enqueue(service_b, reason4, <<"payload4">>, <<"client2">>),
    sofia_dlq:enqueue(service_b, reason5, <<"payload5">>, <<"client3">>),
    timer:sleep(50),
    
    {ok, Entries} = sofia_dlq:list(),
    ?assertEqual(5, length(Entries)),
    
    %% Prune with max_entries = 3 (should drop 2 oldest entries)
    ?assertEqual({ok, {0, 2}}, sofia_dlq:prune(604800000, 3)),
    {ok, Remaining} = sofia_dlq:list(),
    ?assertEqual(3, length(Remaining)),
    
    %% Prune with TTL = 0 (should expire all entries)
    ?assertEqual({ok, {3, 0}}, sofia_dlq:prune(0, 1000)),
    {ok, FinalEntries} = sofia_dlq:list(),
    ?assertEqual(0, length(FinalEntries)),
    
    ok = sofia_dlq:purge().

test_rate_limiter_reset() ->
    Client = <<"reset_test_client">>,
    ok = sofia_rate_limiter:set_sla(Client, 1.0, 2.0),
    ?assertEqual(ok, sofia_rate_limiter:check_rate(Client)),
    ?assertEqual(ok, sofia_rate_limiter:check_rate(Client)),
    ?assertEqual({error, rate_limited}, sofia_rate_limiter:check_rate(Client)),
    ?assertEqual(ok, sofia_rate_limiter:reset_bucket(Client)),
    ?assertEqual(ok, sofia_rate_limiter:check_rate(Client)).

test_tracer_ewma() ->
    ok = sofia_tracer:clear(),
    ?assertEqual(0, sofia_tracer:get_ewma_latency(ewma_svc, node())),

    %% Start and end a span with measurable delay
    TraceId = sofia_tracer:generate_id(),
    {ok, SpanId1} = sofia_tracer:start_span(TraceId, ewma_svc, undefined),
    timer:sleep(5),
    ok = sofia_tracer:end_span(TraceId, SpanId1),
    Ewma1 = sofia_tracer:get_ewma_latency(ewma_svc, node()),
    ?assert(Ewma1 > 0),

    %% Force adaptive sampling to 0.0 (drop Mnesia persistence) and verify EWMA still updates
    ok = sofia_tracer:set_max_memory(10.0),
    ?assertEqual({ok, 0.0}, sofia_tracer:get_sampling_rate()),
    {ok, SpanId2} = sofia_tracer:start_span(TraceId, ewma_svc_dropped, undefined),
    timer:sleep(5),
    ok = sofia_tracer:end_span(TraceId, SpanId2),
    EwmaDropped = sofia_tracer:get_ewma_latency(ewma_svc_dropped, node()),
    ?assert(EwmaDropped > 0),
    ok = sofia_tracer:set_max_memory(100000000.0),

    %% Verify multi-node-safe mailbox inspection helper
    TestPid = spawn(fun() -> receive stop -> ok end end),
    TestPid ! m1,
    TestPid ! m2,
    ?assertEqual({ok, 2}, sofia_router:get_mailbox_len(TestPid)),
    exit(TestPid, kill),
    timer:sleep(20),
    ?assertEqual(undefined, sofia_router:get_mailbox_len(TestPid)),

    ok = sofia_tracer:clear(),
    ?assertEqual(0, sofia_tracer:get_ewma_latency(ewma_svc, node())).

test_dlq_query() ->
    ok = sofia_dlq:purge(),
    T0 = erlang:system_time(millisecond),
    sofia_dlq:enqueue(q_svc_a, rate_limited, <<"p1">>, <<"c1">>),
    timer:sleep(15),
    T1 = erlang:system_time(millisecond),
    sofia_dlq:enqueue(q_svc_a, circuit_open, <<"p2">>, <<"c1">>),
    sofia_dlq:enqueue(q_svc_b, circuit_open, <<"p3">>, <<"c2">>),
    timer:sleep(50),
    T2 = erlang:system_time(millisecond),

    {ok, BySvc} = sofia_dlq:query(#{service => q_svc_a}),
    ?assertEqual(2, length(BySvc)),

    {ok, ByReason} = sofia_dlq:query(#{reason => circuit_open}),
    ?assertEqual(2, length(ByReason)),

    {ok, ByBoth} = sofia_dlq:query(#{service => q_svc_a, reason => circuit_open}),
    ?assertEqual(1, length(ByBoth)),

    {ok, ByTime} = sofia_dlq:query(#{from_ts => T1, to_ts => T2}),
    ?assertEqual(2, length(ByTime)),

    {ok, Early} = sofia_dlq:query(#{from_ts => T0, to_ts => T1 - 1}),
    ?assertEqual(1, length(Early)),

    ok = sofia_dlq:purge().

test_supervisor_ets_preservation() ->
    ok = sofia_config:set(persist_after_crash_key, <<"preserved_val">>),
    OldBreaker = whereis(sofia_breaker),
    ?assert(is_pid(OldBreaker)),
    exit(OldBreaker, kill),
    %% Wait for one_for_all restart to finish
    timer:sleep(100),
    NewBreaker = whereis(sofia_breaker),
    ?assert(is_pid(NewBreaker)),
    ?assertNotEqual(OldBreaker, NewBreaker),
    %% Supervisor-owned ETS table must preserve the config entry across worker restart
    ?assertEqual(<<"preserved_val">>, sofia_config:get(persist_after_crash_key)).

test_breaker_single_half_open_probe() ->
    Svc = single_probe_svc,
    ok = sofia_breaker:reset(Svc),
    Opts = #{max_failures => 1, reset_timeout => 50},
    ?assertEqual({error, boom}, sofia_breaker:call(Svc, fun() -> {error, boom} end, Opts)),
    ?assertEqual({ok, open}, sofia_breaker:get_state(Svc)),
    timer:sleep(65),

    Parent = self(),
    ProbeFun = fun() ->
        timer:sleep(80),
        {ok, probe_ok}
    end,
    P1 = spawn(fun() -> Parent ! {r, sofia_breaker:call(Svc, ProbeFun, Opts)} end),
    P2 = spawn(fun() -> Parent ! {r, sofia_breaker:call(Svc, ProbeFun, Opts)} end),
    _ = {P1, P2},
    R1 = receive {r, X1} -> X1 after 2000 -> timeout end,
    R2 = receive {r, X2} -> X2 after 2000 -> timeout end,
    Sorted = lists:sort([R1, R2]),
    ?assertEqual([{error, circuit_open}, {ok, probe_ok}], Sorted),
    ?assertEqual({ok, closed}, sofia_breaker:get_state(Svc)),
    ok = sofia_breaker:reset(Svc).





