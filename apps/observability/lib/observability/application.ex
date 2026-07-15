defmodule Observability.Application do
  @moduledoc """
  Boots the observability app.

  ## Why this module exists

  Every other umbrella app (`booking_service`, `payment_service`,
  `rabbitmq_service`, `sqs_service`, `pipelines`) depends on `:observability`
  so that Mix starts this application *before* theirs — meaning the
  Prometheus exporter is already listening by the time any pipeline emits
  its first Broadway telemetry event or domain event. Nothing in those apps
  calls into this supervisor directly; they just fire `:telemetry.execute/3`
  events (via `Observability.Events`) that this process's aggregator has
  already subscribed to.

  ## Supervision tree

      Observability.Supervisor (one_for_one)
      └── TelemetryMetricsPrometheus  — attaches to every event listed in
                                         Observability.Definitions.metrics/0
                                         and serves the aggregated result
                                         over HTTP as Prometheus text format

  `:telemetry_poller` isn't listed above — it ships its own Application
  that starts automatically the moment it's a dependency, periodically
  emitting `[:vm, :memory]`, `[:vm, :total_run_queue_lengths]`, and
  `[:vm, :system_counts]` on its own. We just declare `last_value/2` metrics
  for those event names in `Observability.Definitions` and they show up for
  free.
  """

  use Application

  @impl true
  def start(_type, _args) do
    port = Application.get_env(:observability, :port, 9568)

    children = [
      {TelemetryMetricsPrometheus, metrics: Observability.Definitions.metrics(), port: port}
    ]

    opts = [strategy: :one_for_one, name: Observability.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
