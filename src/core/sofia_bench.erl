-module(sofia_bench).
-export([run/0, run_ablation/0, run_ablation/2,
         run_scalability_matrix/0, run_scalability_matrix/1,
         run_same_beam_echo/2, run_micro_ci/0, run_fault_and_resource/0,
         run_all_json/0]).

run() ->
    io:format("Starting SOFIA Benchmarks...~n"),
    %% Setup applications
    application:start(sasl),
    application:ensure_all_started(sofia),

    %% 1. Direct local call
    DirectFun = fun() -> ok end,
    T1_start = erlang:system_time(nanosecond),
    loop(100000, DirectFun),
    T1_end = erlang:system_time(nanosecond),
    DirectLatency = (T1_end - T1_start) / 100000.0 / 1000.0, %% microsec

    %% 2. Circuit breaker call (closed)
    BreakerFun = fun() -> ok end,
    sofia_breaker:call(bench_service, BreakerFun),
    T2_start = erlang:system_time(nanosecond),
    loop(100000, fun() -> sofia_breaker:call(bench_service, BreakerFun) end),
    T2_end = erlang:system_time(nanosecond),
    BreakerLatency = (T2_end - T2_start) / 100000.0 / 1000.0, %% microsec

    %% 3. Registry discover
    Pid = self(),
    sofia_registry:register_service(bench_service, Pid),
    T3_start = erlang:system_time(nanosecond),
    loop(50000, fun() -> sofia_registry:discover(bench_service) end),
    T3_end = erlang:system_time(nanosecond),
    RegistryLatency = (T3_end - T3_start) / 50000.0 / 1000.0, %% microsec
    sofia_registry:deregister_service(bench_service, Pid),

    %% 4. Rate Limiter check (Mnesia transaction)
    sofia_rate_limiter:set_sla(<<"bench_client">>, 1000000.0, 1000000.0), %% very high rate so we don't get limited
    T4_start = erlang:system_time(nanosecond),
    loop(20000, fun() -> sofia_rate_limiter:check_rate(<<"bench_client">>) end),
    T4_end = erlang:system_time(nanosecond),
    RateLimitLatency = (T4_end - T4_start) / 20000.0 / 1000.0, %% microsec

    %% 5. DLQ Enqueue (Mnesia transaction)
    T5_start = erlang:system_time(nanosecond),
    loop(20000, fun() -> sofia_dlq:enqueue(bench_service, test_reason, <<"payload">>, <<"client">>) end),
    T5_end = erlang:system_time(nanosecond),
    DLQLatency = (T5_end - T5_start) / 20000.0 / 1000.0, %% microsec

    %% 6. Config Set (ETS write + cast)
    T6_start = erlang:system_time(nanosecond),
    loop(50000, fun() -> sofia_config:set(bench_config_key, 42) end),
    T6_end = erlang:system_time(nanosecond),
    ConfigLatency = (T6_end - T6_start) / 50000.0 / 1000.0, %% microsec

    %% 7. TCP Loopback Roundtrip (Simulated SOTA Sidecar/Cache network overhead)
    {ok, TCPPort, ListenSocket, EchoServerPid} = start_echo_server(),
    {ok, Socket} = gen_tcp:connect("localhost", TCPPort, [binary, {packet, 0}, {active, false}, {nodelay, true}]),
    T7_start = erlang:system_time(nanosecond),
    loop(5000, fun() ->
        gen_tcp:send(Socket, <<"ping">>),
        {ok, <<"ping">>} = gen_tcp:recv(Socket, 0)
    end),
    T7_end = erlang:system_time(nanosecond),
    TCPRoundtrip = (T7_end - T7_start) / 5000.0 / 1000.0,
    gen_tcp:close(Socket),
    gen_tcp:close(ListenSocket),
    exit(EchoServerPid, kill),

    %% 8. HTTP Gateway Roundtrip (Simulated Consul/Registry HTTP REST lookup)
    inets:start(),
    T8_start = erlang:system_time(nanosecond),
    loop(500, fun() ->
        {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://localhost:8080/health", []}, [], [])
    end),
    T8_end = erlang:system_time(nanosecond),
    HTTPRoundtrip = (T8_end - T8_start) / 500.0 / 1000.0,

    %% 9. Real Redis GET Latency (over local TCP loopback)
    RedisLatency = case gen_tcp:connect("localhost", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, RedisSocket} ->
            %% Warm up & Set key
            ok = gen_tcp:send(RedisSocket, <<"*3\r\n$3\r\nSET\r\n$8\r\ntest_key\r\n$2\r\n42\r\n">>),
            {ok, _} = gen_tcp:recv(RedisSocket, 0),
            T9_start = erlang:system_time(nanosecond),
            loop(5000, fun() ->
                ok = gen_tcp:send(RedisSocket, <<"*2\r\n$3\r\nGET\r\n$8\r\ntest_key\r\n">>),
                {ok, _} = gen_tcp:recv(RedisSocket, 0)
            end),
            T9_end = erlang:system_time(nanosecond),
            gen_tcp:close(RedisSocket),
            (T9_end - T9_start) / 5000.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 10. Real Consul KV GET Latency (over local HTTP REST)
    ConsulConfigLatency = case httpc:request(put, {"http://localhost:8500/v1/kv/test_key", [], "text/plain", "42"}, [], []) of
        {ok, _} ->
            T10_start = erlang:system_time(nanosecond),
            loop(500, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://localhost:8500/v1/kv/test_key", []}, [], [])
            end),
            T10_end = erlang:system_time(nanosecond),
            (T10_end - T10_start) / 500.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 11. Real Consul Service Discovery Latency (over local HTTP REST)
    ConsulDiscLatency = case httpc:request(put, {"http://localhost:8500/v1/agent/service/register", [], "application/json", "{\"ID\": \"test_service\", \"Name\": \"test_service\", \"Address\": \"127.0.0.1\", \"Port\": 8080}"}, [], []) of
        {ok, _} ->
            T11_start = erlang:system_time(nanosecond),
            loop(500, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://localhost:8500/v1/catalog/service/test_service", []}, [], [])
            end),
            T11_end = erlang:system_time(nanosecond),
            httpc:request(put, {"http://localhost:8500/v1/agent/service/deregister/test_service", [], "", ""}, [], []),
            (T11_end - T11_start) / 500.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 12. Authentication (SOFIA vs SOTA/Redis)
    TimestampBin = integer_to_binary(erlang:system_time(second)),
    ok = sofia_auth:set_client_secret(<<"bench_client">>, <<"secret_key">>),
    {ok, SigHex} = sofia_auth:sign_payload(<<"bench_client">>, TimestampBin, <<"test_payload">>),
    
    T_auth_sofia_start = erlang:system_time(nanosecond),
    loop(50000, fun() -> 
        ok = sofia_auth:verify_payload(<<"bench_client">>, TimestampBin, SigHex, <<"test_payload">>)
    end),
    T_auth_sofia_end = erlang:system_time(nanosecond),
    AuthSOFIALatency = (T_auth_sofia_end - T_auth_sofia_start) / 50000.0 / 1000.0,

    AuthSOTALatency = case gen_tcp:connect("localhost", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, AuthRedisSocket} ->
            ok = gen_tcp:send(AuthRedisSocket, <<"*3\r\n$3\r\nSET\r\n$17\r\nauth:bench_client\r\n$10\r\nsecret_key\r\n">>),
            {ok, _} = gen_tcp:recv(AuthRedisSocket, 0),
            T_auth_sota_start = erlang:system_time(nanosecond),
            loop(5000, fun() ->
                ok = gen_tcp:send(AuthRedisSocket, <<"*2\r\n$3\r\nGET\r\n$17\r\nauth:bench_client\r\n">>),
                {ok, RedisRes} = gen_tcp:recv(AuthRedisSocket, 0),
                Secret = case RedisRes of
                    <<"$", _/binary>> ->
                        binary:part(RedisRes, byte_size(RedisRes) - 12, 10);
                    _ ->
                        <<"secret_key">>
                end,
                DataToSign = <<<<"bench_client">>/binary, ".", TimestampBin/binary, ".", <<"test_payload">>/binary>>,
                ExpectedSig = crypto:mac(hmac, sha256, Secret, DataToSign),
                ExpectedHex = << <<(hex_digit(N)):8>> || <<N:4>> <= ExpectedSig >>,
                SigHex =:= ExpectedHex
            end),
            T_auth_sota_end = erlang:system_time(nanosecond),
            gen_tcp:close(AuthRedisSocket),
            (T_auth_sota_end - T_auth_sota_start) / 5000.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 13. Contract Schema Validation (SOFIA vs SOTA/Consul)
    Schema = #{<<"param1">> => integer, <<"param2">> => binary},
    Contract = #{methods => #{<<"test_method">> => #{input_schema => Schema}}},
    Payload = #{<<"param1">> => 42, <<"param2">> => <<"hello">>},
    ContractJson = jsx:encode(Contract),
    
    T_contract_sofia_start = erlang:system_time(nanosecond),
    loop(50000, fun() ->
        ok = sofia_contract:validate_request(Contract, <<"test_method">>, Payload)
    end),
    T_contract_sofia_end = erlang:system_time(nanosecond),
    ContractSOFIALatency = (T_contract_sofia_end - T_contract_sofia_start) / 50000.0 / 1000.0,

    ContractSOTALatency = case httpc:request(put, {"http://localhost:8500/v1/kv/contracts/bench_service", [], "application/json", ContractJson}, [], []) of
        {ok, _} ->
            T_contract_sota_start = erlang:system_time(nanosecond),
            loop(500, fun() ->
                {ok, {{_, 200, _}, _, Body}} = httpc:request(get, {"http://localhost:8500/v1/kv/contracts/bench_service?raw", []}, [], []),
                Decoded = jsx:decode(list_to_binary(Body), [return_maps]),
                Methods = maps:get(<<"methods">>, Decoded),
                MethodSpec = maps:get(<<"test_method">>, Methods),
                InputSchemaRaw = maps:get(<<"input_schema">>, MethodSpec),
                InputSchema = maps:map(fun(_, V) -> binary_to_existing_atom(V, utf8) end, InputSchemaRaw),
                ContractSpec = #{methods => #{<<"test_method">> => #{input_schema => InputSchema}}},
                ok = sofia_contract:validate_request(ContractSpec, <<"test_method">>, Payload)
            end),
            T_contract_sota_end = erlang:system_time(nanosecond),
            (T_contract_sota_end - T_contract_sota_start) / 500.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 14. QoS-Aware Routing (SOFIA vs SOTA/Consul)
    RoutingPid = spawn(fun L() -> receive stop -> ok; _ -> L() end end),
    ok = sofia_registry:register_service(routing_service, RoutingPid),
    RoutingFun = fun(_P, Pids) -> {ok, hd(Pids)} end,

    T_route_sofia_start = erlang:system_time(nanosecond),
    loop(20000, fun() ->
        {ok, _} = sofia_router:route(routing_service, #{}, RoutingFun)
    end),
    T_route_sofia_end = erlang:system_time(nanosecond),
    RouteSOFIALatency = (T_route_sofia_end - T_route_sofia_start) / 20000.0 / 1000.0,
    sofia_registry:deregister_service(routing_service, RoutingPid),
    exit(RoutingPid, kill),

    RouteSOTALatency = case httpc:request(put, {"http://localhost:8500/v1/agent/service/register", [], "application/json", "{\"ID\": \"routing_service\", \"Name\": \"routing_service\", \"Address\": \"127.0.0.1\", \"Port\": 8080}"}, [], []) of
        {ok, _} ->
            T_route_sota_start = erlang:system_time(nanosecond),
            loop(500, fun() ->
                {ok, {{_, 200, _}, _, Body}} = httpc:request(get, {"http://localhost:8500/v1/health/service/routing_service", []}, [], []),
                Services = jsx:decode(list_to_binary(Body), [return_maps]),
                [FirstService | _] = Services,
                _ServiceNode = maps:get(<<"Service">>, FirstService)
            end),
            T_route_sota_end = erlang:system_time(nanosecond),
            httpc:request(put, {"http://localhost:8500/v1/agent/service/deregister/routing_service", [], "", ""}, [], []),
            (T_route_sota_end - T_route_sota_start) / 500.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 15. Distributed Tracing (SOFIA vs SOTA/HTTP)
    TraceId = sofia_tracer:generate_id(),
    T_trace_sofia_start = erlang:system_time(nanosecond),
    loop(20000, fun() ->
        {ok, SpanId} = sofia_tracer:start_span(TraceId, bench_span, undefined),
        ok = sofia_tracer:end_span(TraceId, SpanId)
    end),
    T_trace_sofia_end = erlang:system_time(nanosecond),
    TraceSOFIALatency = (T_trace_sofia_end - T_trace_sofia_start) / 20000.0 / 1000.0,

    TraceSOTALatency = case httpc:request(get, {"http://localhost:8500/v1/status/leader", []}, [], []) of
        {ok, _} ->
            TracePayload = jsx:encode(#{
                <<"traceId">> => TraceId,
                <<"spanId">> => sofia_tracer:generate_id(),
                <<"name">> => <<"bench_span">>,
                <<"startTime">> => erlang:system_time(microsecond),
                <<"endTime">> => erlang:system_time(microsecond) + 100
            }),
            T_trace_sota_start = erlang:system_time(nanosecond),
            loop(500, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(put, {"http://localhost:8500/v1/kv/traces/bench_span", [], "application/json", TracePayload}, [], [])
            end),
            T_trace_sota_end = erlang:system_time(nanosecond),
            (T_trace_sota_end - T_trace_sota_start) / 500.0 / 1000.0;
        _ ->
            undefined
    end,

    %% 16. Saga Orchestration (SOFIA vs SOTA/Redis)
    ActionFun = fun() -> {ok, result} end,
    CompFun = fun(_) -> ok end,
    Steps = [{ActionFun, CompFun}, {ActionFun, CompFun}],

    T_saga_sofia_start = erlang:system_time(nanosecond),
    loop(20000, fun() ->
        {ok, _} = sofia_saga:execute(Steps)
    end),
    T_saga_sofia_end = erlang:system_time(nanosecond),
    SagaSOFIALatency = (T_saga_sofia_end - T_saga_sofia_start) / 20000.0 / 1000.0,

    SagaSOTALatency = case gen_tcp:connect("localhost", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, SagaRedisSocket} ->
            T_saga_sota_start = erlang:system_time(nanosecond),
            loop(5000, fun() -> run_sota_saga(SagaRedisSocket, 2) end),
            T_saga_sota_end = erlang:system_time(nanosecond),
            gen_tcp:close(SagaRedisSocket),
            (T_saga_sota_end - T_saga_sota_start) / 5000.0 / 1000.0;
        _ ->
            undefined
    end,

    io:format("Direct Local Call:                         ~.4f microsec~n", [DirectLatency]),
    io:format("Circuit Breaker Call (Closed):             ~.4f microsec~n", [BreakerLatency]),
    io:format("Registry Service Discovery:                ~.4f microsec~n", [RegistryLatency]),
    io:format("Rate Limiter Check (Mnesia):               ~.4f microsec~n", [RateLimitLatency]),
    io:format("DLQ Enqueue (Mnesia):                      ~.4f microsec~n", [DLQLatency]),
    io:format("Config Update (ETS + RPC):                 ~.4f microsec~n", [ConfigLatency]),
    io:format("SOFIA Auth Verification:                   ~.4f microsec~n", [AuthSOFIALatency]),
    io:format("SOFIA Contract Verification:               ~.4f microsec~n", [ContractSOFIALatency]),
    io:format("SOFIA QoS Dynamic Routing:                 ~.4f microsec~n", [RouteSOFIALatency]),
    io:format("SOFIA Distributed Tracing:                 ~.4f microsec~n", [TraceSOFIALatency]),
    io:format("SOFIA Saga Orchestration:                  ~.4f microsec~n", [SagaSOFIALatency]),

    io:format("Simulated TCP Loopback Roundtrip (SOTA):   ~.4f microsec~n", [TCPRoundtrip]),
    io:format("Simulated HTTP Gateway Roundtrip (SOTA):   ~.4f microsec~n", [HTTPRoundtrip]),
    case RedisLatency of
        undefined -> ok;
        _ -> io:format("Actual Redis GET Latency (SOTA):           ~.4f microsec~n", [RedisLatency])
    end,
    case ConsulConfigLatency of
        undefined -> ok;
        _ -> io:format("Actual Consul KV GET Latency (SOTA):       ~.4f microsec~n", [ConsulConfigLatency])
    end,
    case ConsulDiscLatency of
        undefined -> ok;
        _ -> io:format("Actual Consul Service Discovery (SOTA):    ~.4f microsec~n", [ConsulDiscLatency])
    end,
    case AuthSOTALatency of
        undefined -> ok;
        _ -> io:format("Actual Redis Auth Lookup + HMAC (SOTA):    ~.4f microsec~n", [AuthSOTALatency])
    end,
    case ContractSOTALatency of
        undefined -> ok;
        _ -> io:format("Actual Consul Contract HTTP Fetch (SOTA):  ~.4f microsec~n", [ContractSOTALatency])
    end,
    case RouteSOTALatency of
        undefined -> ok;
        _ -> io:format("Actual Consul QoS Health Route (SOTA):     ~.4f microsec~n", [RouteSOTALatency])
    end,
    case TraceSOTALatency of
        undefined -> ok;
        _ -> io:format("Actual HTTP Trace Collector Post (SOTA):   ~.4f microsec~n", [TraceSOTALatency])
    end,
    case SagaSOTALatency of
        undefined -> ok;
        _ -> io:format("Actual Redis Saga WAL Status Sync (SOTA):  ~.4f microsec~n", [SagaSOTALatency])
    end,

    run_scalability(),

    application:stop(sofia),
    application:stop(sasl),
    ok.

loop(0, _) -> ok;
loop(N, Fun) ->
    Fun(),
    loop(N-1, Fun).

start_echo_server() ->
    {ok, ListenSocket} = gen_tcp:listen(0, [binary, {packet, 0}, {active, false}, {reuseaddr, true}, {nodelay, true}]),
    {ok, Port} = inet:port(ListenSocket),
    Pid = spawn(fun() -> accept_loop(ListenSocket) end),
    {ok, Port, ListenSocket, Pid}.

accept_loop(ListenSocket) ->
    case gen_tcp:accept(ListenSocket) of
        {ok, Socket} ->
            spawn(fun() -> echo_loop(Socket) end),
            accept_loop(ListenSocket);
        _ ->
            ok
    end.

echo_loop(Socket) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, Data} ->
            gen_tcp:send(Socket, Data),
            echo_loop(Socket);
        {error, closed} ->
            ok
    end.

hex_digit(N) when N >= 0, N =< 9 -> N + $0;
hex_digit(N) when N >= 10, N =< 15 -> N - 10 + $a.

run_scalability() ->
    Sizes = [2, 4, 8, 16, 32],
    Trials = 50,
    io:format("~nSaga Scalability (Problem Size vs Execution Time):~n"),
    RedisSocket = case gen_tcp:connect("localhost", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, Sock} -> Sock;
        _ -> undefined
    end,
    lists:foreach(fun(N) ->
        %% SOFIA Saga
        ActionFun = fun() -> {ok, result} end,
        CompFun = fun(_) -> ok end,
        Steps = [{ActionFun, CompFun} || _ <- lists:seq(1, N)],
        
        SOFIATimes = [
            begin
                T_start = erlang:system_time(nanosecond),
                {ok, _} = sofia_saga:execute(Steps),
                T_end = erlang:system_time(nanosecond),
                (T_end - T_start) / 1000.0 %% microsec
            end || _ <- lists:seq(1, Trials)
        ],
        SOFIAMean = mean(SOFIATimes),
        SOFIAStd = std_dev(SOFIATimes, SOFIAMean),
        
        %% SOTA Saga
        SOTAMean = case RedisSocket of
            undefined -> undefined;
            _ ->
                SOTATimes = [
                    begin
                        T_start2 = erlang:system_time(nanosecond),
                        run_sota_saga(RedisSocket, N),
                        T_end2 = erlang:system_time(nanosecond),
                        (T_end2 - T_start2) / 1000.0 %% microsec
                    end || _ <- lists:seq(1, Trials)
                ],
                SOTAMeanVal = mean(SOTATimes),
                SOTAStdVal = std_dev(SOTATimes, SOTAMeanVal),
                {SOTAMeanVal, SOTAStdVal}
        end,
        
        case SOTAMean of
            undefined ->
                io:format("Steps: ~2b | SOFIA: ~.2f +/- ~.2f us~n", [N, SOFIAMean, SOFIAStd]);
            {SMean, SStd} ->
                io:format("Steps: ~2b | SOFIA: ~.2f +/- ~.2f us | SOTA: ~.2f +/- ~.2f us~n", 
                          [N, SOFIAMean, SOFIAStd, SMean, SStd])
        end
    end, Sizes),
    case RedisSocket of
        undefined -> ok;
        _ -> gen_tcp:close(RedisSocket)
    end,
    ok.

run_sota_saga(Socket, N) ->
    ok = gen_tcp:send(Socket, <<"*3\r\n$3\r\nSET\r\n$15\r\nsaga:status:123\r\n$7\r\nrunning\r\n">>),
    {ok, <<"+OK\r\n">>} = gen_tcp:recv(Socket, 0),
    lists:foreach(fun(I) ->
        StepName = list_to_binary("step" ++ integer_to_list(I)),
        LenName = integer_to_binary(byte_size(StepName)),
        Cmd = <<"*4\r\n$4\r\nHSET\r\n$14\r\nsaga:steps:123\r\n$", LenName/binary, "\r\n", StepName/binary, "\r\n$2\r\nok\r\n">>,
        ok = gen_tcp:send(Socket, Cmd),
        {ok, <<":", _/binary>>} = gen_tcp:recv(Socket, 0)
    end, lists:seq(1, N)),
    ok = gen_tcp:send(Socket, <<"*3\r\n$3\r\nSET\r\n$15\r\nsaga:status:123\r\n$9\r\ncompleted\r\n">>),
    {ok, <<"+OK\r\n">>} = gen_tcp:recv(Socket, 0),
    ok.

mean(List) ->
    lists:sum(List) / length(List).

std_dev(List, Mean) ->
    DiffSq = [(X - Mean) * (X - Mean) || X <- List],
    math:sqrt(lists:sum(DiffSq) / length(List)).

std_dev_sample(List) when length(List) =< 1 ->
    0.0;
std_dev_sample(List) ->
    M = mean(List),
    N = length(List),
    DiffSq = [(X - M) * (X - M) || X <- List],
    math:sqrt(lists:sum(DiffSq) / float(N - 1)).

percentile(Sorted, Len, P) ->
    Idx = erlang:min(Len, erlang:max(1, round(Len * P))),
    lists:nth(Idx, Sorted).

%% ===================================================================
%% Run All Reproducible JSON Suites
%% ===================================================================

run_all_json() ->
    run_micro_ci(),
    run_fault_and_resource(),
    run_ablation(),
    run_scalability_matrix(),
    ok.

%% ===================================================================
%% Full Statistical Micro-Benchmarks + Live SOTA + Saga Scalability
%% ===================================================================

run_micro_ci() ->
    application:start(sasl),
    application:ensure_all_started(sofia),
    inets:start(),
    catch sofia_tracer:clear(),
    ok = sofia_rate_limiter:set_sla(<<"micro_client">>, 1.0e9, 1.0e9),
    ok = sofia_auth:set_client_secret(<<"micro_client">>, <<"micro_secret">>),
    TsBin = integer_to_binary(erlang:system_time(second)),
    {ok, SigHex} = sofia_auth:sign_payload(<<"micro_client">>, TsBin, <<"test_payload">>),
    Contract = #{methods => #{<<"test_method">> => #{input_schema => #{<<"param1">> => integer, <<"param2">> => binary}}}},
    ContractPayload = #{<<"param1">> => 42, <<"param2">> => <<"hello">>},
    Pid = self(),
    ok = sofia_registry:register_service(micro_bench_svc, Pid),
    RoutingPid = spawn(fun L() -> receive stop -> ok; _ -> L() end end),
    ok = sofia_registry:register_service(micro_routing_svc, RoutingPid),
    RoutingFun = fun(_P, Pids) -> {ok, hd(Pids)} end,
    ActionFun = fun() -> {ok, result} end,
    CompFun = fun(_) -> ok end,
    SagaSteps = [{ActionFun, CompFun}, {ActionFun, CompFun}],
    sofia_breaker:reset(micro_breaker),
    KRuns = 10,

    LocalSpecs = [
        {"discovery_pg", "Service Discovery (pg)", 10000,
         fun() -> {ok, _} = sofia_registry:discover(micro_bench_svc) end},
        {"circuit_breaker_ets", "Circuit Breaker Check (ETS)", 10000,
         fun() -> ok = sofia_breaker:call(micro_breaker, fun() -> ok end) end},
        {"config_update_ets", "Config Update (Local ETS)", 10000,
         fun() -> ok = sofia_config:set(micro_cfg_key, 42) end},
        {"dlq_enqueue_cast", "DLQ Enqueue Cast", 10000,
         fun() -> ok = sofia_dlq:enqueue(micro_bench_svc, test_reason, <<"payload">>, <<"client">>) end},
        {"rate_limiter_mnesia", "Rate Limiter (Mnesia Tx)", 2000,
         fun() -> ok = sofia_rate_limiter:check_rate(<<"micro_client">>) end},
        {"hmac_gateway_auth", "HMAC Gateway Auth", 2000,
         fun() -> ok = sofia_auth:verify_payload(<<"micro_client">>, TsBin, SigHex, <<"test_payload">>) end},
        {"contract_validation", "Contract Schema Validation", 10000,
         fun() -> ok = sofia_contract:validate_request(Contract, <<"test_method">>, ContractPayload) end},
        {"qos_dynamic_routing", "QoS Dynamic Routing (EWMA)", 2000,
         fun() -> {ok, _} = sofia_router:route(micro_routing_svc, #{}, RoutingFun) end},
        {"distributed_tracing_span", "Distributed Tracing Span", 2000,
         fun() ->
             Tid = sofia_tracer:generate_id(),
             {ok, Sid} = sofia_tracer:start_span(Tid, micro_bench_svc, undefined),
             ok = sofia_tracer:end_span(Tid, Sid)
         end},
        {"saga_wal_2step", "Saga Orchestration WAL", 2000,
         fun() -> {ok, _} = sofia_saga:execute(SagaSteps) end}
    ],

    io:format("~n=== Statistical Micro-Benchmarks (K=~b runs) ===~n", [KRuns]),
    LocalResults = [measure_micro_ci(Id, Label, NRun, KRuns, Fun) || {Id, Label, NRun, Fun} <- LocalSpecs],

    ok = sofia_registry:deregister_service(micro_bench_svc, Pid),
    ok = sofia_registry:deregister_service(micro_routing_svc, RoutingPid),
    RoutingPid ! stop,
    catch sofia_dlq:purge(),
    catch sofia_tracer:clear(),

    %% Live SOTA middleware baselines (K=10 independent runs, TCP_NODELAY enabled)
    {ok, TCPPort, ListenSocket, EchoServerPid} = start_echo_server(),
    {ok, TCPSock} = gen_tcp:connect("127.0.0.1", TCPPort, [binary, {packet, 0}, {active, false}, {nodelay, true}]),
    TcpEchoCI = measure_sota_ci("tcp_echo_us", 500, KRuns, fun() ->
        ok = gen_tcp:send(TCPSock, <<"ping">>),
        {ok, <<"ping">>} = gen_tcp:recv(TCPSock, 0)
    end),
    gen_tcp:close(TCPSock),
    gen_tcp:close(ListenSocket),
    exit(EchoServerPid, kill),

    HttpGwCI = measure_sota_ci("http_gateway_us", 100, KRuns, fun() ->
        {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://127.0.0.1:8080/health", []}, [], [])
    end),

    RedisGetCI = case gen_tcp:connect("127.0.0.1", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, RS} ->
            ok = gen_tcp:send(RS, <<"*3\r\n$3\r\nSET\r\n$8\r\ntest_key\r\n$2\r\n42\r\n">>),
            {ok, <<"+OK\r\n">>} = gen_tcp:recv(RS, 0),
            V = measure_sota_ci("redis_get_us", 500, KRuns, fun() ->
                ok = gen_tcp:send(RS, <<"*2\r\n$3\r\nGET\r\n$8\r\ntest_key\r\n">>),
                {ok, _} = gen_tcp:recv(RS, 0)
            end),
            gen_tcp:close(RS),
            V;
        _ -> null
    end,

    RedisAuthCI = case gen_tcp:connect("127.0.0.1", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, ARS} ->
            ok = gen_tcp:send(ARS, <<"*3\r\n$3\r\nSET\r\n$17\r\nauth:micro_client\r\n$12\r\nmicro_secret\r\n">>),
            {ok, <<"+OK\r\n">>} = gen_tcp:recv(ARS, 0),
            V2 = measure_sota_ci("redis_auth_us", 500, KRuns, fun() ->
                ok = gen_tcp:send(ARS, <<"*2\r\n$3\r\nGET\r\n$17\r\nauth:micro_client\r\n">>),
                {ok, _RedisRes} = gen_tcp:recv(ARS, 0),
                DataToSign = <<"micro_client.", TsBin/binary, ".test_payload">>,
                _ = crypto:mac(hmac, sha256, <<"micro_secret">>, DataToSign)
            end),
            gen_tcp:close(ARS),
            V2;
        _ -> null
    end,

    RedisSagaCI = case gen_tcp:connect("127.0.0.1", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, SRS} ->
            V3 = measure_sota_ci("redis_saga_2step_us", 200, KRuns, fun() -> run_sota_saga(SRS, 2) end),
            gen_tcp:close(SRS),
            V3;
        _ -> null
    end,

    ConsulDiscCI = case httpc:request(put, {"http://127.0.0.1:8500/v1/agent/service/register", [], "application/json",
                                            "{\"ID\":\"test_service\",\"Name\":\"test_service\",\"Address\":\"127.0.0.1\",\"Port\":8080}"}, [], []) of
        {ok, _} ->
            V4 = measure_sota_ci("consul_discovery_us", 100, KRuns, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://127.0.0.1:8500/v1/catalog/service/test_service", []}, [], [])
            end),
            httpc:request(put, {"http://127.0.0.1:8500/v1/agent/service/deregister/test_service", [], "", ""}, [], []),
            V4;
        _ -> null
    end,

    ConsulKvCI = case httpc:request(put, {"http://127.0.0.1:8500/v1/kv/test_key", [], "text/plain", "42"}, [], []) of
        {ok, _} ->
            measure_sota_ci("consul_kv_us", 100, KRuns, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(get, {"http://127.0.0.1:8500/v1/kv/test_key", []}, [], [])
            end);
        _ -> null
    end,

    ContractJson = jsx:encode(Contract),
    ConsulContractCI = case httpc:request(put, {"http://127.0.0.1:8500/v1/kv/contracts/micro_svc", [], "application/json", ContractJson}, [], []) of
        {ok, _} ->
            measure_sota_ci("consul_contract_us", 100, KRuns, fun() ->
                {ok, {{_, 200, _}, _, Body}} = httpc:request(get, {"http://127.0.0.1:8500/v1/kv/contracts/micro_svc?raw", []}, [], []),
                Decoded = jsx:decode(list_to_binary(Body), [return_maps]),
                Methods = maps:get(<<"methods">>, Decoded),
                MethodSpec = maps:get(<<"test_method">>, Methods),
                InputSchemaRaw = maps:get(<<"input_schema">>, MethodSpec),
                InputSchema = maps:map(fun(_, Val) -> binary_to_existing_atom(Val, utf8) end, InputSchemaRaw),
                ContractSpec = #{methods => #{<<"test_method">> => #{input_schema => InputSchema}}},
                ok = sofia_contract:validate_request(ContractSpec, <<"test_method">>, ContractPayload)
            end);
        _ -> null
    end,

    ConsulRouteCI = case httpc:request(put, {"http://127.0.0.1:8500/v1/agent/service/register", [], "application/json",
                                             "{\"ID\":\"routing_service\",\"Name\":\"routing_service\",\"Address\":\"127.0.0.1\",\"Port\":8080}"}, [], []) of
        {ok, _} ->
            V5 = measure_sota_ci("consul_route_us", 100, KRuns, fun() ->
                {ok, {{_, 200, _}, _, Body}} = httpc:request(get, {"http://127.0.0.1:8500/v1/health/service/routing_service", []}, [], []),
                [First | _] = jsx:decode(list_to_binary(Body), [return_maps]),
                _ = maps:get(<<"Service">>, First)
            end),
            httpc:request(put, {"http://127.0.0.1:8500/v1/agent/service/deregister/routing_service", [], "", ""}, [], []),
            V5;
        _ -> null
    end,

    ConsulTraceCI = case httpc:request(get, {"http://127.0.0.1:8500/v1/status/leader", []}, [], []) of
        {ok, _} ->
            TraceJson = jsx:encode(#{
                <<"traceId">> => sofia_tracer:generate_id(),
                <<"spanId">> => sofia_tracer:generate_id(),
                <<"name">> => <<"bench_span">>,
                <<"startTime">> => erlang:system_time(microsecond),
                <<"endTime">> => erlang:system_time(microsecond) + 100
            }),
            measure_sota_ci("consul_trace_us", 100, KRuns, fun() ->
                {ok, {{_, 200, _}, _, _}} = httpc:request(put, {"http://127.0.0.1:8500/v1/kv/traces/bench_span", [], "application/json", TraceJson}, [], [])
            end);
        _ -> null
    end,

    %% Saga step scalability N = [2, 4, 8, 16, 32] (50 trials each)
    SagaSizes = [2, 4, 8, 16, 32],
    SagaTrials = 50,
    SagaSock = case gen_tcp:connect("127.0.0.1", 6379, [binary, {active, false}, {nodelay, true}]) of
        {ok, Sck} -> Sck;
        _ -> undefined
    end,
    SagaScaling = lists:map(fun(N) ->
        StepsN = [{ActionFun, CompFun} || _ <- lists:seq(1, N)],
        SofTimes = [begin
            T1 = erlang:monotonic_time(nanosecond),
            {ok, _} = sofia_saga:execute(StepsN),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, SagaTrials)],
        SofMean = mean(SofTimes),
        SofStd = std_dev_sample(SofTimes),
        {SotaMean, SotaStd} = case SagaSock of
            undefined -> {null, null};
            _ ->
                STimes = [begin
                    T1 = erlang:monotonic_time(nanosecond),
                    run_sota_saga(SagaSock, N),
                    T2 = erlang:monotonic_time(nanosecond),
                    (T2 - T1) / 1000.0
                end || _ <- lists:seq(1, SagaTrials)],
                SM = mean(STimes),
                {SM, std_dev_sample(STimes)}
        end,
        io:format("Saga N=~2b | SOFIA=~.2f +/- ~.2f us | Redis=~p +/- ~p us~n",
                  [N, SofMean, SofStd, SotaMean, SotaStd]),
        #{n => N, sofia_mean_us => SofMean, sofia_std_us => SofStd,
          sota_mean_us => SotaMean, sota_std_us => SotaStd}
    end, SagaSizes),
    case SagaSock of undefined -> ok; _ -> gen_tcp:close(SagaSock) end,

    SotaCIMap = #{
        tcp_echo_us => TcpEchoCI, http_gateway_us => HttpGwCI,
        redis_get_us => RedisGetCI, redis_auth_us => RedisAuthCI,
        redis_saga_2step_us => RedisSagaCI,
        consul_discovery_us => ConsulDiscCI,
        consul_kv_us => ConsulKvCI,
        consul_contract_us => ConsulContractCI,
        consul_route_us => ConsulRouteCI,
        consul_trace_us => ConsulTraceCI
    },
    SotaMeanMap = maps:map(fun(_K, null) -> null; (_K, M) -> maps:get(mean_us, M) end, SotaCIMap),

    write_micro_json("benchmarks/results/microbench_results.json",
                     LocalResults,
                     SotaMeanMap,
                     SotaCIMap,
                     SagaScaling),
    ok.

measure_micro_ci(Id, Label, NRun, KRuns, Fun) ->
    _ = [Fun() || _ <- lists:seq(1, min(100, max(10, NRun div 10)))],
    Runs = [
        [begin
            T1 = erlang:monotonic_time(nanosecond),
            Fun(),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, NRun)]
     || _ <- lists:seq(1, KRuns)],
    RunMeans = [mean(R) || R <- Runs],
    Pooled = lists:sort(lists:append(Runs)),
    NTotal = length(Pooled),
    GMean = mean(Pooled),
    RStd = std_dev_sample(RunMeans),
    CiMargin = 1.96 * RStd / math:sqrt(float(KRuns)),
    P50 = percentile(Pooled, NTotal, 0.50),
    P99 = percentile(Pooled, NTotal, 0.99),
    P999 = percentile(Pooled, NTotal, 0.999),
    Max = lists:last(Pooled),
    io:format("  ~s (N_run=~b, K=~b): Mean=~.2f us | Std=~.2f | 95% CI [~.2f, ~.2f] | P50=~.2f | P99=~.2f | Max=~.2f~n",
              [Label, NRun, KRuns, GMean, RStd, GMean - CiMargin, GMean + CiMargin, P50, P99, Max]),
    #{
        id => Id, label => Label, n_run => NRun, k_runs => KRuns,
        total_samples => NTotal, mean_us => GMean, run_std_us => RStd,
        ci95_low_us => GMean - CiMargin, ci95_high_us => GMean + CiMargin,
        p50_us => P50, p99_us => P99, p99_9_us => P999, max_us => Max
    }.

measure_avg_us(Iterations, Fun) ->
    _ = [Fun() || _ <- lists:seq(1, min(20, max(5, Iterations div 20)))],
    T1 = erlang:monotonic_time(nanosecond),
    loop(Iterations, Fun),
    T2 = erlang:monotonic_time(nanosecond),
    (T2 - T1) / float(Iterations) / 1000.0.

measure_sota_ci(Label, NRun, KRuns, Fun) ->
    _ = [Fun() || _ <- lists:seq(1, min(20, max(5, NRun div 10)))],
    Runs = [
        [begin
            T1 = erlang:monotonic_time(nanosecond),
            Fun(),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, NRun)]
     || _ <- lists:seq(1, KRuns)],
    RunMeans = [mean(R) || R <- Runs],
    Pooled = lists:sort(lists:append(Runs)),
    NTotal = length(Pooled),
    GMean = mean(Pooled),
    RStd = std_dev_sample(RunMeans),
    CiMargin = 1.96 * RStd / math:sqrt(float(KRuns)),
    P50 = percentile(Pooled, NTotal, 0.50),
    P99 = percentile(Pooled, NTotal, 0.99),
    io:format("  SOTA ~s (N_run=~b, K=~b): Mean=~.2f us | Std=~.2f | 95% CI [~.2f, ~.2f] | P50=~.2f | P99=~.2f~n",
              [Label, NRun, KRuns, GMean, RStd, GMean - CiMargin, GMean + CiMargin, P50, P99]),
    #{
        n_run => NRun, k_runs => KRuns, total_samples => NTotal,
        mean_us => GMean, run_std_us => RStd,
        ci95_low_us => GMean - CiMargin, ci95_high_us => GMean + CiMargin,
        p50_us => P50, p99_us => P99
    }.

fmt_opt_float(null) -> "null";
fmt_opt_float(V) when is_number(V) -> lists:flatten(io_lib:format("~.4f", [float(V)])).

fmt_opt_ci(null) -> "null";
fmt_opt_ci(M) when is_map(M) ->
    lists:flatten(io_lib:format(
        "{\"n_run\": ~b, \"k_runs\": ~b, \"total_samples\": ~b, "
        "\"mean_us\": ~.4f, \"run_std_us\": ~.4f, "
        "\"ci95_low_us\": ~.4f, \"ci95_high_us\": ~.4f, "
        "\"p50_us\": ~.4f, \"p99_us\": ~.4f}",
        [maps:get(n_run, M), maps:get(k_runs, M), maps:get(total_samples, M),
         maps:get(mean_us, M), maps:get(run_std_us, M),
         maps:get(ci95_low_us, M), maps:get(ci95_high_us, M),
         maps:get(p50_us, M), maps:get(p99_us, M)]
    )).

write_micro_json(Path, LocalResults, SotaMap, SotaCIMap, SagaScaling) ->
    ok = filelib:ensure_dir(Path),
    LocalEntries = [lists:flatten(io_lib:format(
        "    {\"id\": \"~s\", \"label\": \"~s\", \"n_run\": ~b, \"k_runs\": ~b, \"total_samples\": ~b, "
        "\"mean_us\": ~.4f, \"run_std_us\": ~.4f, \"ci95_low_us\": ~.4f, \"ci95_high_us\": ~.4f, "
        "\"p50_us\": ~.4f, \"p99_us\": ~.4f, \"p99_9_us\": ~.4f, \"max_us\": ~.4f}",
        [maps:get(id, R), maps:get(label, R), maps:get(n_run, R), maps:get(k_runs, R),
         maps:get(total_samples, R), maps:get(mean_us, R), maps:get(run_std_us, R),
         maps:get(ci95_low_us, R), maps:get(ci95_high_us, R), maps:get(p50_us, R),
         maps:get(p99_us, R), maps:get(p99_9_us, R), maps:get(max_us, R)]
    )) || R <- LocalResults],
    SagaEntries = [lists:flatten(io_lib:format(
        "    {\"n\": ~b, \"sofia_mean_us\": ~.4f, \"sofia_std_us\": ~.4f, \"sota_mean_us\": ~s, \"sota_std_us\": ~s}",
        [maps:get(n, S), maps:get(sofia_mean_us, S), maps:get(sofia_std_us, S),
         fmt_opt_float(maps:get(sota_mean_us, S)), fmt_opt_float(maps:get(sota_std_us, S))]
    )) || S <- SagaScaling],
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"erts_version\": \"~s\",\n"
        "    \"schedulers_online\": ~b,\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"local_subsystems\": [\n~s\n  ],\n"
        "  \"sota_baselines\": {\n"
        "    \"tcp_echo_us\": ~s,\n"
        "    \"http_gateway_us\": ~s,\n"
        "    \"redis_get_us\": ~s,\n"
        "    \"redis_auth_us\": ~s,\n"
        "    \"redis_saga_2step_us\": ~s,\n"
        "    \"consul_discovery_us\": ~s,\n"
        "    \"consul_kv_us\": ~s,\n"
        "    \"consul_contract_us\": ~s,\n"
        "    \"consul_route_us\": ~s,\n"
        "    \"consul_trace_us\": ~s\n"
        "  },\n"
        "  \"sota_ci\": {\n"
        "    \"tcp_echo_us\": ~s,\n"
        "    \"http_gateway_us\": ~s,\n"
        "    \"redis_get_us\": ~s,\n"
        "    \"redis_auth_us\": ~s,\n"
        "    \"redis_saga_2step_us\": ~s,\n"
        "    \"consul_discovery_us\": ~s,\n"
        "    \"consul_kv_us\": ~s,\n"
        "    \"consul_contract_us\": ~s,\n"
        "    \"consul_route_us\": ~s,\n"
        "    \"consul_trace_us\": ~s\n"
        "  },\n"
        "  \"saga_scalability\": [\n~s\n  ]\n"
        "}\n",
        [erlang:system_info(otp_release), erlang:system_info(version),
         erlang:system_info(schedulers_online), erlang:system_time(second),
         string:join(LocalEntries, ",\n"),
         fmt_opt_float(maps:get(tcp_echo_us, SotaMap)),
         fmt_opt_float(maps:get(http_gateway_us, SotaMap)),
         fmt_opt_float(maps:get(redis_get_us, SotaMap)),
         fmt_opt_float(maps:get(redis_auth_us, SotaMap)),
         fmt_opt_float(maps:get(redis_saga_2step_us, SotaMap)),
         fmt_opt_float(maps:get(consul_discovery_us, SotaMap)),
         fmt_opt_float(maps:get(consul_kv_us, SotaMap)),
         fmt_opt_float(maps:get(consul_contract_us, SotaMap)),
         fmt_opt_float(maps:get(consul_route_us, SotaMap)),
         fmt_opt_float(maps:get(consul_trace_us, SotaMap)),
         fmt_opt_ci(maps:get(tcp_echo_us, SotaCIMap)),
         fmt_opt_ci(maps:get(http_gateway_us, SotaCIMap)),
         fmt_opt_ci(maps:get(redis_get_us, SotaCIMap)),
         fmt_opt_ci(maps:get(redis_auth_us, SotaCIMap)),
         fmt_opt_ci(maps:get(redis_saga_2step_us, SotaCIMap)),
         fmt_opt_ci(maps:get(consul_discovery_us, SotaCIMap)),
         fmt_opt_ci(maps:get(consul_kv_us, SotaCIMap)),
         fmt_opt_ci(maps:get(consul_contract_us, SotaCIMap)),
         fmt_opt_ci(maps:get(consul_route_us, SotaCIMap)),
         fmt_opt_ci(maps:get(consul_trace_us, SotaCIMap)),
         string:join(SagaEntries, ",\n")]
    ),
    ok = file:write_file(Path, Json),
    io:format("Wrote micro-benchmark JSON to ~s~n", [Path]).

%% ===================================================================
%% Resource Footprint & Fault-Injection Recovery Measurements
%% ===================================================================

run_fault_and_resource() ->
    %% 1. Warm application restart latency (ensure started once, then stop/start sofia)
    application:start(sasl),
    {ok, _} = application:ensure_all_started(sofia),
    ok = application:stop(sofia),
    BootStart = erlang:monotonic_time(nanosecond),
    {ok, _} = application:ensure_all_started(sofia),
    BootEnd = erlang:monotonic_time(nanosecond),
    WarmRestartMs = (BootEnd - BootStart) / 1.0e6,

    %% 2. Single registered sofia_service_skeleton (gen_server) memory footprint
    {ok, SampleWorker} = sofia_service_skeleton:start_link(res_sample_svc),
    timer:sleep(10),
    {memory, SingleProcBytes} = erlang:process_info(SampleWorker, memory),
    ok = sofia_service_skeleton:stop(SampleWorker),

    %% 3. Total BEAM memory with 10,000 registered sofia_service_skeleton (gen_server) actors
    erlang:garbage_collect(),
    timer:sleep(20),
    MemBefore10k = erlang:memory(total),
    PoolProcs = [begin
        {ok, P} = sofia_service_skeleton:start_link(res_pool_svc),
        P
    end || _ <- lists:seq(1, 10000)],
    timer:sleep(50),
    MemWith10k = erlang:memory(total),
    lists:foreach(fun(P) -> ok = sofia_service_skeleton:stop(P) end, PoolProcs),
    timer:sleep(50),

    %% 4. Supervisor one_for_all crash recovery latency
    OldBreaker = whereis(sofia_breaker),
    CrashStart = erlang:monotonic_time(nanosecond),
    exit(OldBreaker, kill),
    wait_for_restart(OldBreaker),
    CrashEnd = erlang:monotonic_time(nanosecond),
    SupRecoveryMs = (CrashEnd - CrashStart) / 1.0e6,

    %% 5. Circuit breaker trip & open fail-fast latency
    sofia_breaker:reset(fault_breaker),
    FailFun = fun() -> {error, simulated_timeout} end,
    {error, simulated_timeout} = sofia_breaker:call(fault_breaker, FailFun),
    {error, simulated_timeout} = sofia_breaker:call(fault_breaker, FailFun),
    {error, simulated_timeout} = sofia_breaker:call(fault_breaker, FailFun),
    {ok, open} = sofia_breaker:get_state(fault_breaker),
    OpenFailUs = measure_avg_us(10000, fun() ->
        {error, circuit_open} = sofia_breaker:call(fault_breaker, fun() -> ok end)
    end),
    sofia_breaker:reset(fault_breaker),

    OutPath = "benchmarks/results/fault_resource_results.json",
    ok = filelib:ensure_dir(OutPath),
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"erts_version\": \"~s\",\n"
        "    \"timestamp_utc\": ~b,\n"
        "    \"actor_type\": \"sofia_service_skeleton (gen_server)\"\n"
        "  },\n"
        "  \"warm_app_restart_ms\": ~.4f,\n"
        "  \"single_actor_bytes\": ~b,\n"
        "  \"single_actor_kb\": ~.4f,\n"
        "  \"beam_mem_before_10k_mb\": ~.4f,\n"
        "  \"beam_mem_with_10k_mb\": ~.4f,\n"
        "  \"beam_delta_10k_mb\": ~.4f,\n"
        "  \"supervisor_one_for_all_recovery_ms\": ~.4f,\n"
        "  \"breaker_open_fast_fail_us\": ~.4f\n"
        "}\n",
        [erlang:system_info(otp_release), erlang:system_info(version),
         erlang:system_time(second),
         WarmRestartMs, SingleProcBytes, SingleProcBytes / 1024.0,
         MemBefore10k / 1048576.0, MemWith10k / 1048576.0,
         (MemWith10k - MemBefore10k) / 1048576.0,
         SupRecoveryMs, OpenFailUs]
    ),
    ok = file:write_file(OutPath, Json),
    io:format("Fault/Resource: warm_restart=~.2f ms | gen_server_actor=~.2f KB | 10k_actors_total=~.2f MB (delta=~.2f MB) | sup_recovery=~.2f ms | breaker_open=~.2f us~n",
              [WarmRestartMs, SingleProcBytes / 1024.0, MemWith10k / 1048576.0,
               (MemWith10k - MemBefore10k) / 1048576.0, SupRecoveryMs, OpenFailUs]),
    ok.

wait_for_restart(OldBreaker) ->
    Workers = [sofia_registry, sofia_breaker, sofia_config, sofia_gateway,
               sofia_router, sofia_transformer, sofia_saga, sofia_tracer,
               sofia_rate_limiter, sofia_dlq],
    AllUp = lists:all(fun(W) ->
        case whereis(W) of
            undefined -> false;
            Pid when W =:= sofia_breaker, Pid =:= OldBreaker -> false;
            Pid -> is_process_alive(Pid)
        end
    end, Workers),
    case AllUp of
        true -> ok;
        false ->
            erlang:yield(),
            wait_for_restart(OldBreaker)
    end.

%% ===================================================================
%% Same-BEAM Head-to-Head Echo Benchmark (paired with CloudI harness)
%% ===================================================================

run_same_beam_echo(PerRun, KRuns)
  when is_integer(PerRun), PerRun > 0,
       is_integer(KRuns), KRuns > 0 ->
    BootStart = erlang:monotonic_time(nanosecond),
    application:start(sasl),
    application:ensure_all_started(sofia),
    {ok, EchoPid} = sofia_service_skeleton:start_link(cloudi_parity_echo),
    BootEnd = erlang:monotonic_time(nanosecond),
    BootMs = (BootEnd - BootStart) / 1.0e6,

    Payload = <<"ping">>,
    %% Warmup
    lists:foreach(fun(_) ->
        {ok, P} = sofia_registry:discover(cloudi_parity_echo),
        {ok, Payload} = gen_server:call(P, {echo, Payload})
    end, lists:seq(1, 100)),

    %% K independent runs of service discovery + internal request-reply
    Runs = [
        [begin
            T1 = erlang:monotonic_time(nanosecond),
            {ok, P} = sofia_registry:discover(cloudi_parity_echo),
            {ok, Payload} = gen_server:call(P, {echo, Payload}),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, PerRun)]
     || _ <- lists:seq(1, KRuns)],

    RunMeans = [mean(R) || R <- Runs],
    Pooled = lists:sort(lists:append(Runs)),
    NTotal = length(Pooled),
    GMean = mean(Pooled),
    RStd = std_dev_sample(RunMeans),
    CiMargin = 1.96 * RStd / math:sqrt(float(KRuns)),
    MemMb = erlang:memory(total) / 1048576.0,

    %% Concurrent client throughput scaling with ready/go barrier (matches CloudI harness)
    ClientLevels = [1, 4, 16, 64, 256],
    ThrEntries = lists:map(fun(NumClients) ->
        OpsPerClient = 100,
        Parent = self(),
        Workers = [spawn_link(fun() ->
            Parent ! {ready, self()},
            receive go -> ok end,
            lists:foreach(fun(_) ->
                {ok, P} = sofia_registry:discover(cloudi_parity_echo),
                {ok, Payload} = gen_server:call(P, {echo, Payload})
            end, lists:seq(1, OpsPerClient)),
            Parent ! {done, self()}
        end) || _ <- lists:seq(1, NumClients)],
        [receive {ready, W} -> ok end || W <- Workers],
        Wall0 = erlang:monotonic_time(nanosecond),
        [W ! go || W <- Workers],
        [receive {done, W} -> ok end || W <- Workers],
        Wall1 = erlang:monotonic_time(nanosecond),
        ElapsedSec = erlang:max(1.0e-6, (Wall1 - Wall0) / 1.0e9),
        Thr = (NumClients * OpsPerClient) / ElapsedSec,
        lists:flatten(io_lib:format("{\"clients\": ~b, \"throughput_rps\": ~.2f}", [NumClients, Thr]))
    end, ClientLevels),

    ok = sofia_service_skeleton:stop(EchoPid),

    OutPath = "benchmarks/results/sofia_same_beam_raw.json",
    ok = filelib:ensure_dir(OutPath),
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"runtime\": \"SOFIA in-process Erlang/OTP\",\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"per_run\": ~b,\n"
        "    \"k_runs\": ~b,\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"sofia\": {\n"
        "    \"boot_ms\": ~.2f,\n"
        "    \"beam_memory_mb\": ~.4f,\n"
        "    \"total_samples\": ~b,\n"
        "    \"mean_us\": ~.4f,\n"
        "    \"run_std_us\": ~.4f,\n"
        "    \"ci95_low_us\": ~.4f,\n"
        "    \"ci95_high_us\": ~.4f,\n"
        "    \"p50_us\": ~.4f,\n"
        "    \"p99_us\": ~.4f,\n"
        "    \"p99_9_us\": ~.4f,\n"
        "    \"max_us\": ~.4f,\n"
        "    \"client_throughput\": [~s]\n"
        "  }\n"
        "}\n",
        [erlang:system_info(otp_release), PerRun, KRuns, erlang:system_time(second),
         BootMs, MemMb, NTotal, GMean, RStd,
         GMean - CiMargin, GMean + CiMargin,
         percentile(Pooled, NTotal, 0.50), percentile(Pooled, NTotal, 0.99),
         percentile(Pooled, NTotal, 0.999), lists:last(Pooled),
         string:join(ThrEntries, ", ")]
    ),
    ok = file:write_file(OutPath, Json),
    io:format("SOFIA Same-BEAM Mean=~.2f us (95% CI [~.2f, ~.2f]) | P50=~.2f | P99=~.2f | Boot=~.2f ms | Mem=~.2f MB~n",
              [GMean, GMean - CiMargin, GMean + CiMargin,
               percentile(Pooled, NTotal, 0.50), percentile(Pooled, NTotal, 0.99), BootMs, MemMb]),
    ok.

%% ===================================================================
%% True Independently Measured 10-Stage Pipeline Ablation (Fig. 2)
%% ===================================================================

run_ablation() ->
    run_ablation(10000, 10).

run_ablation(IterationsPerRun, KRuns) ->
    application:start(sasl),
    application:ensure_all_started(sofia),
    catch sofia_tracer:clear(),
    ok = sofia_rate_limiter:set_sla(<<"abl_client">>, 1.0e9, 1.0e9),
    ok = sofia_auth:set_client_secret(<<"abl_client">>, <<"abl_secret">>),

    WorkerPid = spawn(fun L() ->
        receive
            {'$gen_call', From, _Req} ->
                gen_server:reply(From, {ok, ok}),
                L();
            stop -> ok;
            _ -> L()
        end
    end),
    Contract = #{
        methods => #{
            invoke => #{
                input_schema => #{
                    patient_id => binary,
                    billing_cents => integer
                }
            }
        }
    },
    ok = sofia_registry:register_service(abl_svc, WorkerPid, Contract),
    Payload = #{patient_id => <<"pat_1">>, billing_cents => 100},
    Rules = #{billing_cents => amount, patient_id => customer_ref},
    AuthBody = <<"{\"patient_id\":\"pat_1\",\"billing_cents\":100}">>,
    TsBin = integer_to_binary(erlang:system_time(second)),
    {ok, SigHex} = sofia_auth:sign_payload(<<"abl_client">>, TsBin, AuthBody),
    RouterFun = fun(_P, Pids) -> {ok, hd(Pids)} end,
    SagaSteps = [
        {fun() -> {ok, s1} end, fun(_) -> ok end},
        {fun() -> {ok, s2} end, fun(_) -> ok end}
    ],
    sofia_breaker:reset(abl_breaker),

    %% Stage definitions in actual Fig. 2 execution order (cumulative pipelines)
    StageFuns = [
        {0, "raw_actor_call", "Raw Actor Call (gen_server:call)",
         fun() -> {ok, ok} = gen_server:call(WorkerPid, {invoke, Payload}) end},
        {1, "plus_breaker", "+ Circuit Breaker (sofia_breaker)",
         fun() -> {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(WorkerPid, {invoke, Payload}) end) end},
        {2, "plus_registry", "+ Service Discovery (sofia_registry)",
         fun() ->
             {ok, P} = sofia_registry:discover(abl_svc),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {3, "plus_contract", "+ Contract Validation (sofia_contract)",
         fun() ->
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_registry:discover(abl_svc),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {4, "plus_transformer", "+ Payload Transform (sofia_transformer)",
         fun() ->
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_registry:discover(abl_svc),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {5, "plus_router_ewma", "+ QoS Dynamic Routing (sofia_router EWMA)",
         fun() ->
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_router:route(abl_svc, Payload, RouterFun),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {6, "plus_rate_limiter", "+ Rate Limiter (sofia_rate_limiter Mnesia Tx)",
         fun() ->
             ok = sofia_rate_limiter:check_rate(<<"abl_client">>),
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_router:route(abl_svc, Payload, RouterFun),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {7, "plus_hmac_auth", "+ HMAC Ingress Auth (sofia_auth)",
         fun() ->
             ok = sofia_rate_limiter:check_rate(<<"abl_client">>),
             ok = sofia_auth:verify_payload(<<"abl_client">>, TsBin, SigHex, AuthBody),
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_router:route(abl_svc, Payload, RouterFun),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end)
         end},
        {8, "plus_tracer", "+ Distributed Tracing Span (sofia_tracer)",
         fun() ->
             ok = sofia_rate_limiter:check_rate(<<"abl_client">>),
             ok = sofia_auth:verify_payload(<<"abl_client">>, TsBin, SigHex, AuthBody),
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_router:route(abl_svc, Payload, RouterFun),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end),
             Tid = sofia_tracer:generate_id(),
             {ok, Sid} = sofia_tracer:start_span(Tid, abl_svc, undefined),
             ok = sofia_tracer:end_span(Tid, Sid)
         end},
        {9, "plus_saga_wal", "+ Saga WAL Orchestration (sofia_saga)",
         fun() ->
             ok = sofia_rate_limiter:check_rate(<<"abl_client">>),
             ok = sofia_auth:verify_payload(<<"abl_client">>, TsBin, SigHex, AuthBody),
             _N = sofia_transformer:transform(Payload, Rules),
             ok = sofia_contract:validate_request(Contract, invoke, Payload),
             {ok, P} = sofia_router:route(abl_svc, Payload, RouterFun),
             {ok, _} = sofia_breaker:call(abl_breaker, fun() -> gen_server:call(P, {invoke, Payload}) end),
             {ok, _} = sofia_saga:execute(SagaSteps),
             Tid = sofia_tracer:generate_id(),
             {ok, Sid} = sofia_tracer:start_span(Tid, abl_svc, undefined),
             ok = sofia_tracer:end_span(Tid, Sid)
         end}
    ],

    io:format("~n=== 10-Stage Measured Pipeline Ablation (N_run=~b, K=~b) ===~n",
              [IterationsPerRun, KRuns]),
    {ResultsRev, _PrevMean} = lists:foldl(fun({Idx, Id, Label, Fun}, {Acc, PrevMean}) ->
        case Idx of
            8 -> catch sofia_tracer:clear();
            9 -> catch sofia_tracer:clear();
            _ -> ok
        end,
        %% Warmup
        _ = [Fun() || _ <- lists:seq(1, min(100, max(10, IterationsPerRun div 20)))],
        Runs = [
            [begin
                T1 = erlang:monotonic_time(nanosecond),
                Fun(),
                T2 = erlang:monotonic_time(nanosecond),
                (T2 - T1) / 1000.0
            end || _ <- lists:seq(1, IterationsPerRun)]
         || _ <- lists:seq(1, KRuns)],
        RunMeans = [mean(R) || R <- Runs],
        Pooled = lists:append(Runs),
        Sorted = lists:sort(Pooled),
        NTotal = length(Sorted),
        GrandMean = mean(Pooled),
        RunStd = std_dev_sample(RunMeans),
        CiMargin = 1.96 * RunStd / math:sqrt(float(KRuns)),
        Delta = case Idx of 0 -> GrandMean; _ -> GrandMean - PrevMean end,
        P50 = percentile(Sorted, NTotal, 0.50),
        P99 = percentile(Sorted, NTotal, 0.99),
        P999 = percentile(Sorted, NTotal, 0.999),
        Max = lists:last(Sorted),
        io:format("Stage ~b [~s]: Mean=~.2f us (95% CI [~.2f, ~.2f]) | Delta=~.2f us | P50=~.2f | P99=~.2f | Max=~.2f~n",
                  [Idx, Label, GrandMean, GrandMean - CiMargin, GrandMean + CiMargin, Delta, P50, P99, Max]),
        Entry = #{
            stage => Idx,
            id => Id,
            label => Label,
            n_run => IterationsPerRun,
            k_runs => KRuns,
            mean_us => GrandMean,
            run_std_us => RunStd,
            ci95_low_us => GrandMean - CiMargin,
            ci95_high_us => GrandMean + CiMargin,
            marginal_delta_us => Delta,
            p50_us => P50,
            p99_us => P99,
            p99_9_us => P999,
            max_us => Max
        },
        {[Entry | Acc], GrandMean}
    end, {[], 0.0}, StageFuns),

    Results = lists:reverse(ResultsRev),
    write_ablation_json("benchmarks/results/ablation_results.json", Results, IterationsPerRun, KRuns),
    ok = sofia_registry:deregister_service(abl_svc, WorkerPid),
    WorkerPid ! stop,
    ok.

%% ===================================================================
%% Multi-Dimensional Scalability Matrix (Clients, Services, Spans)
%% ===================================================================

run_scalability_matrix() ->
    run_scalability_matrix(full).

run_scalability_matrix(Mode) ->
    application:start(sasl),
    application:ensure_all_started(sofia),
    catch sofia_tracer:clear(),

    {ClientLevels, OpsPerClient, ServiceLevels, SpanLevels, RouteTrials} = case Mode of
        quick ->
            {[1, 4, 16], 100, [10, 50, 200], [0, 200, 1000], 200};
        _ ->
            {[1, 4, 16, 64, 256, 1024], 200, [10, 100, 1000, 5000], [0, 1000, 5000, 20000], 1000}
    end,

    %% Axis 1: Client Concurrency Scaling
    SvcPid = spawn(fun L() ->
        receive
            {'$gen_call', From, ping} -> gen_server:reply(From, pong), L();
            stop -> ok;
            _ -> L()
        end
    end),
    ok = sofia_registry:register_service(scale_svc, SvcPid),
    sofia_breaker:reset(scale_breaker),
    io:format("~n=== Scalability Axis 1: Concurrent Clients ===~n"),
    ClientResults = lists:map(fun(NumClients) ->
        Parent = self(),
        TotalOps = NumClients * OpsPerClient,
        WallStart = erlang:monotonic_time(nanosecond),
        Workers = [
            spawn_link(fun() ->
                Lats = [begin
                    T1 = erlang:monotonic_time(nanosecond),
                    {ok, P} = sofia_registry:discover(scale_svc),
                    pong = sofia_breaker:call(scale_breaker, fun() -> gen_server:call(P, ping) end),
                    T2 = erlang:monotonic_time(nanosecond),
                    (T2 - T1) / 1000.0
                end || _ <- lists:seq(1, OpsPerClient)],
                Parent ! {done, self(), Lats}
            end)
         || _ <- lists:seq(1, NumClients)],
        AllLats = lists:append([receive {done, W, L} -> L end || W <- Workers]),
        WallEnd = erlang:monotonic_time(nanosecond),
        ElapsedSec = erlang:max(1.0e-6, (WallEnd - WallStart) / 1.0e9),
        Throughput = TotalOps / ElapsedSec,
        Sorted = lists:sort(AllLats),
        P50 = percentile(Sorted, length(Sorted), 0.50),
        P99 = percentile(Sorted, length(Sorted), 0.99),
        MemBytes = erlang:memory(total),
        ProcCount = erlang:system_info(process_count),
        io:format("Clients=~4b | Throughput=~8b req/s | P50=~6.2f us | P99=~6.2f us | Mem=~6.2f MB | Procs=~b~n",
                  [NumClients, round(Throughput), P50, P99, MemBytes / 1048576.0, ProcCount]),
        #{
            clients => NumClients,
            total_ops => TotalOps,
            throughput_rps => Throughput,
            p50_us => P50,
            p99_us => P99,
            mean_us => mean(AllLats),
            beam_memory_mb => MemBytes / 1048576.0,
            process_count => ProcCount
        }
    end, ClientLevels),
    ok = sofia_registry:deregister_service(scale_svc, SvcPid),
    SvcPid ! stop,

    %% Axis 2: Registered Service Count Scaling
    io:format("~n=== Scalability Axis 2: Registered Services ===~n"),
    ServiceResults = lists:map(fun(NumServices) ->
        Pids = [begin
            P = spawn(fun L() -> receive stop -> ok; _ -> L() end end),
            SvcName = list_to_atom("reg_scale_" ++ integer_to_list(I)),
            ok = sofia_registry:register_service(SvcName, P, #{}, #{<<"tier">> => integer_to_binary(I rem 5)}),
            {SvcName, P}
        end || I <- lists:seq(1, NumServices)],
        {TargetSvc, _} = hd(Pids),
        DiscLats = [begin
            T1 = erlang:monotonic_time(nanosecond),
            {ok, _} = sofia_registry:discover(TargetSvc),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, RouteTrials)],
        MetaLats = [begin
            T1 = erlang:monotonic_time(nanosecond),
            {ok, _} = sofia_registry:discover_by_metadata(TargetSvc, #{<<"tier">> => <<"1">>}),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, RouteTrials)],
        MemBytes = erlang:memory(total),
        DiscMean = mean(DiscLats),
        MetaMean = mean(MetaLats),
        io:format("Services=~4b | discover=~6.2f us | discover_meta=~6.2f us | Mem=~6.2f MB~n",
                  [NumServices, DiscMean, MetaMean, MemBytes / 1048576.0]),
        lists:foreach(fun({SvcName, P}) ->
            sofia_registry:deregister_service(SvcName, P),
            P ! stop
        end, Pids),
        #{
            services => NumServices,
            discover_mean_us => DiscMean,
            discover_meta_mean_us => MetaMean,
            beam_memory_mb => MemBytes / 1048576.0
        }
    end, ServiceLevels),

    %% Axis 3: Telemetry Span Accumulation (Verifying O(1) EWMA Routing with sampling disabled)
    io:format("~n=== Scalability Axis 3: O(1) EWMA Routing vs. Stored Spans ===~n"),
    ok = sofia_tracer:clear(),
    0 = mnesia:table_info(span, size),
    ok = sofia_tracer:set_target_rate(1.0e9),
    ok = sofia_tracer:set_max_memory(0.0),
    EwmaPid = spawn(fun L() -> receive stop -> ok; _ -> L() end end),
    ok = sofia_registry:register_service(ewma_route_svc, EwmaPid),
    SimpleRouteFun = fun(_, Pids) -> {ok, hd(Pids)} end,
    SpanResults = lists:map(fun(TargetSpanCount) ->
        CurrentSpans = mnesia:table_info(span, size),
        ToInsert = max(0, TargetSpanCount - CurrentSpans),
        Tid = sofia_tracer:generate_id(),
        lists:foreach(fun(_) ->
            {ok, Sid} = sofia_tracer:start_span(Tid, ewma_route_svc, undefined),
            ok = sofia_tracer:end_span(Tid, Sid)
        end, lists:seq(1, ToInsert)),
        ActualSpans = mnesia:table_info(span, size),
        TargetSpanCount = ActualSpans,
        RouteLats = [begin
            T1 = erlang:monotonic_time(nanosecond),
            {ok, _} = sofia_router:route(ewma_route_svc, #{}, SimpleRouteFun),
            T2 = erlang:monotonic_time(nanosecond),
            (T2 - T1) / 1000.0
        end || _ <- lists:seq(1, RouteTrials)],
        Sorted = lists:sort(RouteLats),
        RouteMean = mean(RouteLats),
        RouteP99 = percentile(Sorted, length(Sorted), 0.99),
        SpanMemWords = mnesia:table_info(span, memory),
        SpanMemMb = (SpanMemWords * erlang:system_info(wordsize)) / 1048576.0,
        io:format("StoredSpans=~5b | route_mean=~6.2f us | route_p99=~6.2f us | span_mem=~6.2f MB~n",
                  [ActualSpans, RouteMean, RouteP99, SpanMemMb]),
        #{
            stored_spans => ActualSpans,
            route_mean_us => RouteMean,
            route_p99_us => RouteP99,
            span_table_mb => SpanMemMb
        }
    end, SpanLevels),

    %% Axis 3b: Adaptive Head-Based Sampling Memory Cap Verification
    io:format("~n=== Scalability Axis 3b: Adaptive Sampling Memory Cap ===~n"),
    ok = sofia_tracer:clear(),
    0 = mnesia:table_info(span, size),
    CapMaxBytes = 2.0 * 1048576.0,
    ok = sofia_tracer:set_target_rate(1000.0),
    ok = sofia_tracer:set_max_memory(CapMaxBytes),
    EmitCount = 20000,
    AdaptTid = sofia_tracer:generate_id(),
    lists:foreach(fun(_) ->
        {ok, Sid} = sofia_tracer:start_span(AdaptTid, ewma_route_svc, undefined),
        ok = sofia_tracer:end_span(AdaptTid, Sid)
    end, lists:seq(1, EmitCount)),
    StoredAfter = mnesia:table_info(span, size),
    SpanMemAfterMb = (mnesia:table_info(span, memory) * erlang:system_info(wordsize)) / 1048576.0,
    {ok, AdaptMetrics} = sofia_tracer:get_metrics(),
    EwmaAfterUs = sofia_tracer:get_ewma_latency(ewma_route_svc, node()),
    true = (StoredAfter < EmitCount),
    true = (SpanMemAfterMb =< 2.0),
    io:format("AdaptiveCap: emitted=~b | stored=~b | span_mem=~.4f MB (cap=2.00 MB) | sigma=~.4f | ewma=~b us~n",
              [EmitCount, StoredAfter, SpanMemAfterMb, maps:get(sigma, AdaptMetrics), EwmaAfterUs]),
    AdaptiveSampling = #{
        emitted_spans => EmitCount,
        stored_spans => StoredAfter,
        r_target => maps:get(r_target, AdaptMetrics),
        m_max_mb => CapMaxBytes / 1048576.0,
        span_table_mb => SpanMemAfterMb,
        sigma_final => maps:get(sigma, AdaptMetrics),
        ewma_us => EwmaAfterUs
    },

    ok = sofia_registry:deregister_service(ewma_route_svc, EwmaPid),
    EwmaPid ! stop,
    ok = sofia_tracer:clear(),

    write_scalability_json("benchmarks/results/scalability_results.json",
                           ClientResults, ServiceResults, SpanResults, AdaptiveSampling),
    ok.

write_ablation_json(Path, Results, IterationsPerRun, KRuns) ->
    ok = filelib:ensure_dir(Path),
    Entries = [lists:flatten(io_lib:format(
        "    {\n"
        "      \"stage\": ~b,\n"
        "      \"id\": \"~s\",\n"
        "      \"label\": \"~s\",\n"
        "      \"n_run\": ~b,\n"
        "      \"k_runs\": ~b,\n"
        "      \"mean_us\": ~.4f,\n"
        "      \"run_std_us\": ~.4f,\n"
        "      \"ci95_low_us\": ~.4f,\n"
        "      \"ci95_high_us\": ~.4f,\n"
        "      \"marginal_delta_us\": ~.4f,\n"
        "      \"p50_us\": ~.4f,\n"
        "      \"p99_us\": ~.4f,\n"
        "      \"p99_9_us\": ~.4f,\n"
        "      \"max_us\": ~.4f\n"
        "    }",
        [maps:get(stage, R), maps:get(id, R), maps:get(label, R),
         maps:get(n_run, R), maps:get(k_runs, R), maps:get(mean_us, R),
         maps:get(run_std_us, R), maps:get(ci95_low_us, R), maps:get(ci95_high_us, R),
         maps:get(marginal_delta_us, R), maps:get(p50_us, R), maps:get(p99_us, R),
         maps:get(p99_9_us, R), maps:get(max_us, R)]
    )) || R <- Results],
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"erts_version\": \"~s\",\n"
        "    \"n_run\": ~b,\n"
        "    \"k_runs\": ~b,\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"stages\": [\n~s\n  ]\n"
        "}\n",
        [erlang:system_info(otp_release), erlang:system_info(version),
         IterationsPerRun, KRuns, erlang:system_time(second),
         string:join(Entries, ",\n")]
    ),
    ok = file:write_file(Path, Json),
    io:format("Wrote ablation JSON to ~s~n", [Path]).

write_scalability_json(Path, ClientRes, ServiceRes, SpanRes, AdaptRes) ->
    ok = filelib:ensure_dir(Path),
    ClientJson = [lists:flatten(io_lib:format(
        "    {\"clients\": ~b, \"total_ops\": ~b, \"throughput_rps\": ~.2f, \"mean_us\": ~.4f, \"p50_us\": ~.4f, \"p99_us\": ~.4f, \"beam_memory_mb\": ~.4f, \"process_count\": ~b}",
        [maps:get(clients, R), maps:get(total_ops, R), maps:get(throughput_rps, R),
         maps:get(mean_us, R), maps:get(p50_us, R), maps:get(p99_us, R),
         maps:get(beam_memory_mb, R), maps:get(process_count, R)]
    )) || R <- ClientRes],
    ServiceJson = [lists:flatten(io_lib:format(
        "    {\"services\": ~b, \"discover_mean_us\": ~.4f, \"discover_meta_mean_us\": ~.4f, \"beam_memory_mb\": ~.4f}",
        [maps:get(services, R), maps:get(discover_mean_us, R),
         maps:get(discover_meta_mean_us, R), maps:get(beam_memory_mb, R)]
    )) || R <- ServiceRes],
    SpanJson = [lists:flatten(io_lib:format(
        "    {\"stored_spans\": ~b, \"route_mean_us\": ~.4f, \"route_p99_us\": ~.4f, \"span_table_mb\": ~.4f}",
        [maps:get(stored_spans, R), maps:get(route_mean_us, R),
         maps:get(route_p99_us, R), maps:get(span_table_mb, R)]
    )) || R <- SpanRes],
    AdaptJson = lists:flatten(io_lib:format(
        "  \"adaptive_sampling\": {\n"
        "    \"emitted_spans\": ~b,\n"
        "    \"stored_spans\": ~b,\n"
        "    \"r_target\": ~.2f,\n"
        "    \"m_max_mb\": ~.2f,\n"
        "    \"span_table_mb\": ~.4f,\n"
        "    \"sigma_final\": ~.6f,\n"
        "    \"ewma_us\": ~b\n"
        "  }\n",
        [maps:get(emitted_spans, AdaptRes), maps:get(stored_spans, AdaptRes),
         maps:get(r_target, AdaptRes), maps:get(m_max_mb, AdaptRes),
         maps:get(span_table_mb, AdaptRes), maps:get(sigma_final, AdaptRes),
         maps:get(ewma_us, AdaptRes)]
    )),
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"erts_version\": \"~s\",\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"client_scaling\": [\n~s\n  ],\n"
        "  \"service_scaling\": [\n~s\n  ],\n"
        "  \"span_ewma_scaling\": [\n~s\n  ],\n"
        "~s"
        "}\n",
        [erlang:system_info(otp_release), erlang:system_info(version),
         erlang:system_time(second),
         string:join(ClientJson, ",\n"),
         string:join(ServiceJson, ",\n"),
         string:join(SpanJson, ",\n"),
         AdaptJson]
    ),
    ok = file:write_file(Path, Json),
    io:format("Wrote scalability JSON to ~s~n", [Path]).

