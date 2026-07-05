-module(opentelemetry_shigoto_SUITE).

-compile(export_all).

-include_lib("stdlib/include/assert.hrl").
-include_lib("opentelemetry_api/include/opentelemetry.hrl").
-include_lib("opentelemetry/include/otel_span.hrl").

all() ->
    [insert_span_is_producer, execute_span_is_consumer, queue_poll_span_is_internal].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(telemetry),
    _ = application:load(opentelemetry),
    application:set_env(opentelemetry, processors, [{otel_simple_processor, #{}}]),
    {ok, _} = application:ensure_all_started(opentelemetry),
    ok = opentelemetry_shigoto:setup(),
    Config.

end_per_suite(_Config) ->
    application:stop(opentelemetry),
    application:unload(opentelemetry),
    ok.

init_per_testcase(_, Config) ->
    otel_simple_processor:set_exporter(otel_exporter_pid, self()),
    Config.

end_per_testcase(_, _Config) ->
    otel_simple_processor:set_exporter(none),
    ok.

insert_span_is_producer(_Config) ->
    telemetry:execute(
        [shigoto, job, inserted],
        #{count => 1},
        #{job_id => 1, worker => my_worker, queue => ~"default", priority => 0, domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(<<"shigoto.job.insert my_worker">>),
    ?assertEqual(?SPAN_KIND_PRODUCER, Kind).

execute_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, job, completed],
        #{count => 1, duration => 0, duration_ms => 5, queue_wait_ms => 1},
        #{
            job_id => 1,
            worker => my_worker,
            queue => ~"default",
            attempt => 1,
            priority => 0,
            domain => [shigoto]
        }
    ),
    #span{kind = Kind} = receive_span(<<"shigoto.job.execute my_worker">>),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

queue_poll_span_is_internal(_Config) ->
    telemetry:execute(
        [shigoto, queue, poll],
        #{count => 1, claimed => 0},
        #{queue => ~"default", domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(<<"shigoto.queue.poll">>),
    ?assertEqual(?SPAN_KIND_INTERNAL, Kind).

receive_span(Name) ->
    receive
        {span, Span = #span{name = Name}} -> Span
    after 2000 ->
        ct:fail({no_span, Name})
    end.
