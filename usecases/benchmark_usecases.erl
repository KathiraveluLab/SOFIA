-module(benchmark_usecases).
-export([run/0, run/1, run/3]).

%% Stage-by-stage use case pipeline benchmark harness matching Fig. 2:
%%
%% 1. Municipal Water Quality (256 B, SLA < 500 us):
%%    sofia_rate_limiter -> sofia_gateway (registry + mailbox + translate + breaker)
%%    -> sofia_config:get -> water_quality worker
%%
%% 2. Industrial Carbon Traceability (512 B, SLA < 750 us):
%%    sofia_transformer -> sofia_router (QoS EWMA ranking + >500t rule)
%%    -> sofia_breaker -> carbon_traceability auditor worker
%%
%% 3. Healthcare Outcome Verification (1024 B, SLA < 1200 us):
%%    2-step sofia_saga with Mnesia WAL persistence
%%
%% 4. Education Credentials Verification (384 B, SLA < 400 us):
%%    sofia_registry:discover_by_metadata/2 -> sofia_breaker -> verifier worker
%%
%% 5. Healthcare & Finance Interconnection (2048 B, SLA < 1500 us):
%%    Full 7-stage composite pipeline:
%%    sofia_rate_limiter -> sofia_auth -> sofia_contract -> sofia_transformer
%%    -> sofia_router -> sofia_breaker -> 2-step sofia_saga -> sofia_tracer

run() ->
    run(full).

run(full) ->
    run(10000, 8, 10); %% 100,000 total samples per use case across K=10 independent runs
run(quick) ->
    run(250, 4, 3).    %% 1,000 samples per run x 3 runs for fast verification

run(PerRunIterations, Concurrency, KRuns)
  when is_integer(PerRunIterations), PerRunIterations > 0,
       is_integer(Concurrency), Concurrency > 0,
       is_integer(KRuns), KRuns > 0 ->
    application:ensure_all_started(sofia),
    catch sofia_tracer:clear(),
    application:set_env(sofia, trace_target_rate, 1000.0),
    application:set_env(sofia, trace_max_memory, 100000000.0),
    ok = sofia_rate_limiter:set_sla(<<"uc_client">>, 1.0e9, 1.0e9),
    ok = sofia_auth:set_client_secret(<<"uc_client">>, <<"uc_shared_secret">>),

    TotalPerRun = PerRunIterations,
    io:format("=== Profiling 5 Use Case Pipelines (per_run=~b, concurrency=~b, runs=~b) ===~n",
              [TotalPerRun, Concurrency, KRuns]),

    %% 1. Municipal Water Quality (exact 256-byte JSON payload)
    PidWater = water_quality:start_service(),
    ok = sofia_registry:register_service(water_service, PidWater),
    ok = sofia_config:set(water_ph_min, 650),
    ok = sofia_config:set(water_ph_max, 850),
    WaterBase = #{
        <<"action">> => <<"add_potability_record">>,
        <<"sensor_id">> => <<"sensor_zone_A">>,
        <<"ph">> => 720,
        <<"ppm">> => 150,
        <<"telemetry_blob">> => <<>>
    },
    WaterPad = 256 - byte_size(jsx:encode(WaterBase)),
    true = (WaterPad >= 0),
    PayloadWater = WaterBase#{<<"telemetry_blob">> => binary:copy(<<"w">>, WaterPad)},
    256 = byte_size(jsx:encode(PayloadWater)),
    sofia_breaker:reset(water_breaker),
    WaterFun = fun() ->
        ok = sofia_rate_limiter:check_rate(<<"uc_client">>),
        _MinPh = sofia_config:get(water_ph_min, 650),
        {ok, _} = sofia_gateway:handle_request(water_service, PayloadWater, water_breaker)
    end,
    ResWater = benchmark_uc(
        "Municipal Water Quality",
        "water_quality",
        byte_size(jsx:encode(PayloadWater)), 500.0,
        ["rate_limiter", "config_get", "gateway_translate", "registry_discover", "breaker", "worker"],
        TotalPerRun, Concurrency, KRuns, WaterFun
    ),
    ok = sofia_registry:deregister_service(water_service, PidWater),
    PidWater ! stop,

    %% 2. Industrial Carbon Traceability (exact 512-byte JSON payload)
    PidCarbonStd = carbon_traceability:start_auditor(standard),
    PidCarbonHigh = carbon_traceability:start_auditor(high_capacity),
    ok = sofia_registry:register_service(carbon_auditor, PidCarbonStd),
    ok = sofia_registry:register_service(carbon_auditor, PidCarbonHigh),
    AuditorRouter = fun(Payload, _Pids) ->
        Carbon = maps:get(co2_tons, Payload, 0),
        case Carbon > 500 of
            true -> {ok, PidCarbonHigh};
            false -> {ok, PidCarbonStd}
        end
    end,
    SchemaRules = #{temp_fahrenheit => temperature_f, carbon_tons => co2_tons},
    CarbonBase = #{mill_id => <<"steel_mill_09">>, carbon_tons => 620, temp_fahrenheit => 2200, audit_metadata => <<>>},
    CarbonPad = 512 - byte_size(jsx:encode(CarbonBase)),
    true = (CarbonPad >= 0),
    TelemetryData = CarbonBase#{audit_metadata => binary:copy(<<"c">>, CarbonPad)},
    512 = byte_size(jsx:encode(TelemetryData)),
    sofia_breaker:reset(carbon_breaker),
    CarbonFun = fun() ->
        Norm = sofia_transformer:transform(TelemetryData, SchemaRules),
        {ok, Target} = sofia_router:route(carbon_auditor, Norm, AuditorRouter),
        {ok, _} = sofia_breaker:call(carbon_breaker, fun() ->
            gen_server:call(Target, {carbon_emissions_audit, maps:get(mill_id, TelemetryData), maps:get(co2_tons, Norm)})
        end)
    end,
    ResCarbon = benchmark_uc(
        "Industrial Carbon Traceability",
        "carbon_traceability",
        byte_size(jsx:encode(TelemetryData)), 750.0,
        ["transformer", "router_qos_ewma", "breaker", "worker"],
        TotalPerRun, Concurrency, KRuns, CarbonFun
    ),
    ok = sofia_registry:deregister_service(carbon_auditor, PidCarbonStd),
    ok = sofia_registry:deregister_service(carbon_auditor, PidCarbonHigh),
    PidCarbonStd ! stop,
    PidCarbonHigh ! stop,

    %% 3. Healthcare Outcome Verification (2-step Saga WAL with exact 1,024-byte clinical record)
    ClinicalRecord = binary:copy(<<"h">>, 1024),
    1024 = byte_size(ClinicalRecord),
    SuccessSteps = [
        {fun() -> {ok, {bed_id_104, ClinicalRecord}} end, fun(_B) -> ok end},
        {fun() -> {ok, {insurance_ref_551, ClinicalRecord}} end, fun(_I) -> ok end}
    ],
    HealthcareFun = fun() ->
        {ok, _} = sofia_saga:execute(SuccessSteps)
    end,
    ResHealthcare = benchmark_uc(
        "Healthcare Outcome Verification",
        "healthcare_outcome",
        byte_size(ClinicalRecord), 1200.0,
        ["saga_wal_2step"],
        TotalPerRun, Concurrency, KRuns, HealthcareFun
    ),

    %% 4. Education Credentials Verification (exact 384-byte credential payload)
    PidEdu1 = education_credentials:start_verifier(<<"mit.edu">>),
    PidEdu2 = education_credentials:start_verifier(<<"harvard.edu">>),
    ok = sofia_registry:register_service(credential_verifier, PidEdu1, #{}, #{<<"region">> => <<"us-east">>}),
    ok = sofia_registry:register_service(credential_verifier, PidEdu2, #{}, #{<<"region">> => <<"us-west">>}),
    CredBlob = binary:copy(<<"e">>, 384),
    384 = byte_size(CredBlob),
    sofia_breaker:reset(edu_breaker),
    EduFun = fun() ->
        {ok, TargetPid} = sofia_registry:discover_by_metadata(credential_verifier, #{<<"region">> => <<"us-east">>}),
        {ok, _} = sofia_breaker:call(edu_breaker, fun() ->
            gen_server:call(TargetPid, {verify_credential, <<"stu_123">>, CredBlob})
        end)
    end,
    ResEdu = benchmark_uc(
        "Education Credentials Verification",
        "education_credentials",
        byte_size(CredBlob), 400.0,
        ["registry_metadata", "breaker", "worker"],
        TotalPerRun, Concurrency, KRuns, EduFun
    ),
    ok = sofia_registry:deregister_service(credential_verifier, PidEdu1),
    ok = sofia_registry:deregister_service(credential_verifier, PidEdu2),
    PidEdu1 ! stop,
    PidEdu2 ! stop,

    %% 5. Healthcare & Finance Interconnection (Full 8-stage pipeline with exact 2,048-byte JSON payload)
    ProcessorPid = spawn(fun L() ->
        receive
            {'$gen_call', From, {payment_gateway_charge, _Payload}} ->
                gen_server:reply(From, {ok, stripe_tx_88921}),
                L();
            stop -> ok;
            _ -> L()
        end
    end),
    PortalContract = #{
        methods => #{
            payment_gateway_charge => #{
                input_schema => #{
                    patient_id => binary,
                    billing_cents => integer,
                    method => binary
                }
            }
        }
    },
    ok = sofia_registry:register_service(payment_processor, ProcessorPid, PortalContract),
    BillingBase = #{
        patient_id => <<"pat_9901">>,
        billing_cents => 12500,
        method => <<"stripe">>,
        clinical_context => <<>>
    },
    BillingPad = 2048 - byte_size(jsx:encode(BillingBase)),
    true = (BillingPad >= 0),
    BillingPayload = BillingBase#{clinical_context => binary:copy(<<"p">>, BillingPad)},
    AuthBody = jsx:encode(BillingPayload),
    2048 = byte_size(AuthBody),
    TsBin = integer_to_binary(erlang:system_time(second)),
    {ok, SigHex} = sofia_auth:sign_payload(<<"uc_client">>, TsBin, AuthBody),
    StripeRules = #{billing_cents => amount, patient_id => customer_ref},
    ProcRouter = fun(_P, Pids) -> {ok, hd(Pids)} end,
    PortalSagaSteps = [
        {fun() -> {ok, {stripe_tx_88921, BillingPayload}} end, fun(_) -> {ok, voided} end},
        {fun() -> {ok, appt_booked} end, fun(_) -> ok end}
    ],
    sofia_breaker:reset(stripe_breaker),
    PortalFun = fun() ->
        ok = sofia_rate_limiter:check_rate(<<"uc_client">>),
        ok = sofia_auth:verify_payload(<<"uc_client">>, TsBin, SigHex, AuthBody),
        ok = sofia_contract:validate_request(PortalContract, payment_gateway_charge, BillingPayload),
        _NormParams = sofia_transformer:transform(BillingPayload, StripeRules),
        {ok, TargetProc} = sofia_router:route(payment_processor, BillingPayload, ProcRouter),
        {ok, _} = sofia_breaker:call(stripe_breaker, fun() ->
            gen_server:call(TargetProc, {payment_gateway_charge, BillingPayload})
        end),
        {ok, _} = sofia_saga:execute(PortalSagaSteps),
        TraceId = sofia_tracer:generate_id(),
        {ok, SpanId} = sofia_tracer:start_span(TraceId, payment_processor, undefined),
        ok = sofia_tracer:end_span(TraceId, SpanId)
    end,
    ResPortal = benchmark_uc(
        "Healthcare & Finance Interconnection",
        "portal_interconnection",
        byte_size(AuthBody), 1500.0,
        ["rate_limiter", "hmac_auth", "contract_validation", "transformer",
         "router_qos_ewma", "breaker", "saga_wal_2step", "tracer_span"],
        TotalPerRun, Concurrency, KRuns, PortalFun
    ),
    ok = sofia_registry:deregister_service(payment_processor, ProcessorPid),
    ProcessorPid ! stop,

    Results = [ResWater, ResCarbon, ResHealthcare, ResEdu, ResPortal],
    write_json("benchmarks/results/usecases_results.json", Results, TotalPerRun, Concurrency, KRuns),
    ok.

benchmark_uc(Name, Id, PayloadBytes, SLATargetUs, Stages, TotalPerRun, Concurrency, KRuns, Fun) ->
    %% Warmup
    _ = [Fun() || _ <- lists:seq(1, min(100, max(10, TotalPerRun div 20)))],

    RunData = [run_concurrent_batch(TotalPerRun, Concurrency, Fun) || _ <- lists:seq(1, KRuns)],
    RunMeans = [M || {M, _, _} <- RunData],
    RunThroughputs = [T || {_, T, _} <- RunData],
    AllLatencies = lists:append([L || {_, _, L} <- RunData]),

    Sorted = lists:sort(AllLatencies),
    NTotal = length(Sorted),
    GrandMean = mean(AllLatencies),
    RunStd = std_dev_sample(RunMeans),
    Margin95 = 1.96 * RunStd / math:sqrt(float(KRuns)),
    CiLow = GrandMean - Margin95,
    CiHigh = GrandMean + Margin95,
    Min = hd(Sorted),
    Max = lists:last(Sorted),
    P50 = percentile(Sorted, NTotal, 0.50),
    P95 = percentile(Sorted, NTotal, 0.95),
    P99 = percentile(Sorted, NTotal, 0.99),
    P999 = percentile(Sorted, NTotal, 0.999),
    Violations = length([L || L <- AllLatencies, L > SLATargetUs]),
    SLAComp = 100.0 * (1.0 - (Violations / float(NTotal))),
    MeanThroughput = mean(RunThroughputs),

    io:format("~s (payload=~bB, N=~b, K=~b, c=~b):~n"
              "  Mean: ~.2f us (95% CI [~.2f, ~.2f]) | P50: ~.2f | P99: ~.2f | P99.9: ~.2f | Max: ~.2f us~n"
              "  SLA (<~b us): ~.2f% (Violations: ~b/~b) | Throughput: ~b req/s~n",
              [Name, PayloadBytes, NTotal, KRuns, Concurrency,
               GrandMean, CiLow, CiHigh, P50, P99, P999, Max,
               round(SLATargetUs), SLAComp, Violations, NTotal, round(MeanThroughput)]),

    #{
        id => Id,
        name => Name,
        payload_bytes => PayloadBytes,
        sla_target_us => SLATargetUs,
        stages => Stages,
        total_samples => NTotal,
        k_runs => KRuns,
        concurrency => Concurrency,
        mean_us => GrandMean,
        run_std_us => RunStd,
        ci95_low_us => CiLow,
        ci95_high_us => CiHigh,
        min_us => Min,
        p50_us => P50,
        p95_us => P95,
        p99_us => P99,
        p99_9_us => P999,
        max_us => Max,
        violations => Violations,
        sla_compliance_pct => SLAComp,
        throughput_rps => MeanThroughput
    }.

run_concurrent_batch(TotalOps, Concurrency, Fun) ->
    Parent = self(),
    Base = TotalOps div Concurrency,
    Rem = TotalOps rem Concurrency,
    WallStart = erlang:monotonic_time(nanosecond),
    Workers = [
        spawn_link(fun() ->
            Ops = Base + (case Idx =< Rem of true -> 1; false -> 0 end),
            Lats = [begin
                T1 = erlang:monotonic_time(nanosecond),
                Fun(),
                T2 = erlang:monotonic_time(nanosecond),
                (T2 - T1) / 1000.0
            end || _ <- lists:seq(1, Ops)],
            Parent ! {worker_done, self(), Lats}
        end)
     || Idx <- lists:seq(1, Concurrency)],
    AllLats = lists:append([receive {worker_done, W, L} -> L end || W <- Workers]),
    WallEnd = erlang:monotonic_time(nanosecond),
    ElapsedSec = erlang:max(1.0e-6, (WallEnd - WallStart) / 1.0e9),
    Throughput = length(AllLats) / ElapsedSec,
    {mean(AllLats), Throughput, AllLats}.

percentile(Sorted, Len, P) ->
    Idx = erlang:min(Len, erlang:max(1, round(Len * P))),
    lists:nth(Idx, Sorted).

mean([]) -> 0.0;
mean(List) -> lists:sum(List) / float(length(List)).

std_dev_sample(List) when length(List) =< 1 -> 0.0;
std_dev_sample(List) ->
    M = mean(List),
    N = length(List),
    SumSq = lists:sum([(X - M) * (X - M) || X <- List]),
    math:sqrt(SumSq / float(N - 1)).

write_json(Path, Results, TotalPerRun, Concurrency, KRuns) ->
    ok = filelib:ensure_dir(Path),
    OtpRel = erlang:system_info(otp_release),
    ErtsVer = erlang:system_info(version),
    Schedulers = erlang:system_info(schedulers_online),
    Entries = [format_entry_json(R) || R <- Results],
    Json = io_lib:format(
        "{\n"
        "  \"meta\": {\n"
        "    \"otp_release\": \"~s\",\n"
        "    \"erts_version\": \"~s\",\n"
        "    \"schedulers_online\": ~b,\n"
        "    \"per_run_iterations\": ~b,\n"
        "    \"concurrency\": ~b,\n"
        "    \"k_runs\": ~b,\n"
        "    \"timestamp_utc\": ~b\n"
        "  },\n"
        "  \"use_cases\": [\n~s\n  ]\n"
        "}\n",
        [OtpRel, ErtsVer, Schedulers, TotalPerRun, Concurrency, KRuns,
         erlang:system_time(second), string:join(Entries, ",\n")]
    ),
    ok = file:write_file(Path, Json),
    io:format("Wrote JSON results to ~s~n", [Path]).

format_entry_json(R) ->
    StagesJson = "[" ++ string:join(["\"" ++ S ++ "\"" || S <- maps:get(stages, R)], ", ") ++ "]",
    lists:flatten(io_lib:format(
        "    {\n"
        "      \"id\": \"~s\",\n"
        "      \"name\": \"~s\",\n"
        "      \"payload_bytes\": ~b,\n"
        "      \"sla_target_us\": ~.2f,\n"
        "      \"stages\": ~s,\n"
        "      \"total_samples\": ~b,\n"
        "      \"k_runs\": ~b,\n"
        "      \"concurrency\": ~b,\n"
        "      \"mean_us\": ~.4f,\n"
        "      \"run_std_us\": ~.4f,\n"
        "      \"ci95_low_us\": ~.4f,\n"
        "      \"ci95_high_us\": ~.4f,\n"
        "      \"min_us\": ~.4f,\n"
        "      \"p50_us\": ~.4f,\n"
        "      \"p95_us\": ~.4f,\n"
        "      \"p99_us\": ~.4f,\n"
        "      \"p99_9_us\": ~.4f,\n"
        "      \"max_us\": ~.4f,\n"
        "      \"violations\": ~b,\n"
        "      \"sla_compliance_pct\": ~.4f,\n"
        "      \"throughput_rps\": ~.2f\n"
        "    }",
        [maps:get(id, R), maps:get(name, R), maps:get(payload_bytes, R),
         maps:get(sla_target_us, R), StagesJson, maps:get(total_samples, R),
         maps:get(k_runs, R), maps:get(concurrency, R), maps:get(mean_us, R),
         maps:get(run_std_us, R), maps:get(ci95_low_us, R), maps:get(ci95_high_us, R),
         maps:get(min_us, R), maps:get(p50_us, R), maps:get(p95_us, R),
         maps:get(p99_us, R), maps:get(p99_9_us, R), maps:get(max_us, R),
         maps:get(violations, R), maps:get(sla_compliance_pct, R),
         maps:get(throughput_rps, R)]
    )).
