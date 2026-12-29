-module(sofia_http_bench_server).
-export([start/0, start/1]).

%% Standalone HTTP-ingress SOFIA server for apples-to-apples comparison
%% against the wired Envoy + Consul + Redis composite stack.
%% Serves POST /api/v1/service/payment_processor over Cowboy HTTP with:
%%   1. sofia_rate_limiter (Mnesia token bucket)
%%   2. sofia_auth (HMAC-SHA256 verification)
%%   3. sofia_router + mailbox check + sofia_contract validation + sofia_breaker
%%   4. sofia_transformer (key normalization)
%%   5. 2-step sofia_saga (Mnesia WAL persistence)
%%   6. sofia_tracer (adaptive span + EWMA latency update)

start() ->
    start(8080).

start(Port) when is_integer(Port) ->
    application:start(sasl),
    application:set_env(sofia, gateway_port, Port),
    {ok, _} = application:ensure_all_started(sofia),
    ok = sofia_rate_limiter:set_sla(<<"comp_client">>, 1.0e9, 1.0e9),
    ok = sofia_auth:set_client_secret(<<"comp_client">>, <<"comp_shared_secret">>),

    StripeRules = #{billing_cents => amount, patient_id => customer_ref},
    WorkerPid = spawn(fun L() ->
        receive
            {'$gen_call', From, {payment_gateway_charge, PayloadMap}} ->
                _Norm = sofia_transformer:transform(PayloadMap, StripeRules),
                SagaSteps = [
                    {fun() -> {ok, {<<"stripe_tx_88921">>, PayloadMap}} end, fun(_) -> {ok, voided} end},
                    {fun() -> {ok, appt_booked} end, fun(_) -> ok end}
                ],
                {ok, _} = sofia_saga:execute(SagaSteps),
                TraceId = sofia_tracer:generate_id(),
                {ok, SpanId} = sofia_tracer:start_span(TraceId, payment_processor, undefined),
                ok = sofia_tracer:end_span(TraceId, SpanId),
                gen_server:reply(From, {ok, <<"stripe_tx_88921">>}),
                L();
            stop -> ok;
            _ -> L()
        end
    end),
    PortalContract = #{
        security => hmac,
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
    ok = sofia_registry:register_service(payment_processor, WorkerPid, PortalContract),
    io:format("SOFIA HTTP bench server listening on :~b (OTP ~s, ERTS ~s, schedulers=~b)~n",
              [Port, erlang:system_info(otp_release), erlang:system_info(version),
               erlang:system_info(schedulers_online)]),
    receive
        stop -> ok
    end.
