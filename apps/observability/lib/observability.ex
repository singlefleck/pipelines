defmodule Observability do
  @moduledoc """
  Shared observability for every app in this umbrella.

  ## Why this app exists

  `booking_service`, `payment_service`, `rabbitmq_service`, and
  `sqs_service` all move messages around, but none of them can answer "is
  this healthy right now?" on their own — that requires aggregating counts
  and durations across all of them in one place and exposing it somewhere
  a human (or Grafana) can look. This app is that place: it turns
  `:telemetry` events any pipeline emits into Prometheus metrics served
  over HTTP.

  ## What to look at

  - `Observability.Definitions` — the actual metric list (what's measured,
    what Prometheus metric type it becomes).
  - `Observability.Events` — the domain-level events (`booking_created`,
    `payment_processed`, `payment_failed`) other apps call into.
  - `Observability.Application` — starts the Prometheus HTTP exporter.

  ## Seeing it

  Once any app in the umbrella is running, visit `http://localhost:9568/metrics`
  for the raw Prometheus text output, or point a local Prometheus server at
  that endpoint and graph it in Grafana.
  """
end
