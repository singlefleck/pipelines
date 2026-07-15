defmodule Observability.Definitions do
  @moduledoc """
  The list of metrics this umbrella exposes on `/metrics`.

  ## Why this module exists

  `telemetry_metrics_prometheus` doesn't know what to measure on its own —
  it just aggregates whatever `:telemetry` events you point it at. This
  module is the single place that decides *which* events matter and how
  they become Prometheus metric types (counter vs. distribution). Keeping
  it separate from `Observability.Application` means you can read "what do
  we measure" without also reading "how is the exporter wired up".

  ## Two layers of metrics

  1. **Broadway's own telemetry** — every Broadway pipeline in this
     umbrella (Kafka, RabbitMQ, SQS, and the toy examples in the
     `pipelines` app) automatically emits `[:broadway, :processor, :message,
     *]` and `[:broadway, :batch_processor, *]` events, with zero code
     changes needed in those pipelines. Tagged by `:name` (the topology
     module), so `PaymentService.Pipeline` and `RabbitmqService.Pipeline`
     show up as separate label values on the same metric.

  2. **Our own domain events** — Broadway telemetry tells you "a message
     was processed," not "a booking was created" or "a payment was
     declined because it exceeded the limit." Those are emitted explicitly
     via `Observability.Events` from `booking_service` and the three
     consumer pipelines, so we can see business outcomes, not just
     plumbing.
  """

  import Telemetry.Metrics

  @doc "Returns the full metric list passed to `TelemetryMetricsPrometheus`."
  def metrics do
    [
      # --- VM health (automatic, from :telemetry_poller's own Application) ---
      last_value("vm.memory.total.bytes",
        event_name: [:vm, :memory],
        measurement: :total,
        unit: :byte,
        description: "Total memory allocated by the BEAM VM running this node."
      ),
      last_value("vm.total_run_queue_lengths.total",
        event_name: [:vm, :total_run_queue_lengths],
        measurement: :total,
        description: "Sum of CPU + IO scheduler run queue lengths (rising = the node is falling behind)."
      ),

      # --- Broadway internals (automatic, every pipeline) ---
      counter("broadway.message.processed.count",
        event_name: [:broadway, :processor, :message, :stop],
        tags: [:name],
        description: "Messages that finished handle_message/3, per pipeline."
      ),
      distribution("broadway.message.duration.milliseconds",
        event_name: [:broadway, :processor, :message, :stop],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:name],
        reporter_options: [buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000]],
        description: "How long handle_message/3 took, per pipeline."
      ),
      counter("broadway.message.exception.count",
        event_name: [:broadway, :processor, :message, :exception],
        tags: [:name],
        description: "handle_message/3 calls that raised, per pipeline."
      ),
      counter("broadway.batch.processed.count",
        event_name: [:broadway, :batch_processor, :stop],
        tags: [:name],
        description: "Batches that finished handle_batch/4, per pipeline."
      ),
      distribution("broadway.batch.duration.milliseconds",
        event_name: [:broadway, :batch_processor, :stop],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:name],
        reporter_options: [buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000]],
        description: "How long handle_batch/4 took, per pipeline."
      ),

      # --- Domain events (explicit, via Observability.Events) ---
      counter("hotel_bookings.booking.created.count",
        event_name: [:hotel_bookings, :booking, :created],
        description: "Bookings successfully validated, stored, and published."
      ),
      counter("hotel_bookings.booking.publish_failed.count",
        event_name: [:hotel_bookings, :booking, :publish_failed],
        tags: [:reason],
        description: "Bookings stored locally but not published to Kafka."
      ),
      counter("hotel_bookings.payment.processed.count",
        event_name: [:hotel_bookings, :payment, :processed],
        tags: [:broker],
        description: "Bookings that had a payment successfully simulated, per broker."
      ),
      counter("hotel_bookings.payment.failed.count",
        event_name: [:hotel_bookings, :payment, :failed],
        tags: [:broker, :reason],
        description: "Bookings rejected during payment processing, per broker and reason."
      )
    ]
  end
end
