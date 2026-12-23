-module(opentelemetry_shigoto_SUITE).

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2, end_per_testcase/2]).
-export([
    insert_span_is_producer/1,
    execute_span_is_consumer/1,
    failed_span_is_consumer/1,
    snooze_span_is_consumer/1,
    discard_span_is_consumer/1,
    cancel_span_is_consumer/1,
    batch_span_is_consumer/1,
    queue_poll_span_is_internal/1
]).

-include_lib("stdlib/include/assert.hrl").
-include_lib("opentelemetry_api/include/opentelemetry.hrl").
-include_lib("opentelemetry/include/otel_span.hrl").

all() ->
    [
        insert_span_is_producer,
        execute_span_is_consumer,
        failed_span_is_consumer,
        snooze_span_is_consumer,
        discard_span_is_consumer,
        cancel_span_is_consumer,
        batch_span_is_consumer,
        queue_poll_span_is_internal
    ].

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
    flush_spans(),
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
    #span{kind = Kind} = receive_span(~"shigoto.job.insert my_worker"),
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
    #span{kind = Kind} = receive_span(~"shigoto.job.execute my_worker"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

failed_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, job, failed],
        #{count => 1, duration => 0, duration_ms => 5, queue_wait_ms => 1},
        #{
            job_id => 1,
            worker => my_worker,
            queue => ~"default",
            attempt => 1,
            priority => 0,
            reason => ~"boom",
            domain => [shigoto]
        }
    ),
    #span{kind = Kind, status = Status} = receive_span(~"shigoto.job.execute my_worker"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind),
    ?assertMatch(#status{code = ?OTEL_STATUS_ERROR}, Status).

snooze_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, job, snoozed],
        #{count => 1},
        #{job_id => 1, worker => my_worker, snooze_reason => ~"rate_limited", domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(~"shigoto.job.snooze"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

discard_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, job, discarded],
        #{count => 1},
        #{job_id => 1, worker => my_worker, attempt => 3, domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(~"shigoto.job.discard"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

cancel_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, job, cancelled],
        #{count => 1},
        #{job_id => 1, worker => my_worker, domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(~"shigoto.job.cancel"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

batch_span_is_consumer(_Config) ->
    telemetry:execute(
        [shigoto, batch, completed],
        #{count => 1},
        #{
            batch_id => 1,
            total_jobs => 2,
            completed_jobs => 2,
            discarded_jobs => 0,
            domain => [shigoto]
        }
    ),
    #span{kind = Kind} = receive_span(~"shigoto.batch.complete"),
    ?assertEqual(?SPAN_KIND_CONSUMER, Kind).

queue_poll_span_is_internal(_Config) ->
    telemetry:execute(
        [shigoto, queue, poll],
        #{count => 1, claimed => 0},
        #{queue => ~"default", domain => [shigoto]}
    ),
    #span{kind = Kind} = receive_span(~"shigoto.queue.poll"),
    ?assertEqual(?SPAN_KIND_INTERNAL, Kind).

receive_span(Name) ->
    receive
        {span, Span = #span{name = Name}} -> Span
    after 2000 ->
        ct:fail({no_span, Name})
    end.

flush_spans() ->
    receive
        {span, _} -> flush_spans()
    after 0 -> ok
    end.
