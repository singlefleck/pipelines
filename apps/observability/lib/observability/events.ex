defmodule Observability.Events do
  @moduledoc """
  The only place in this umbrella that calls `:telemetry.execute/3` for
  domain-level (as opposed to Broadway-internal) events.

  ## Why this module exists

  Without this, every app that wants to record a business metric would
  have to know the exact event name/measurement/metadata shape, and a typo
  in one app would silently create a metric `Observability.Definitions`
  never matches. Centralizing it here means the event names are defined
  exactly once, next to the code that turns them into Prometheus metrics
  (`Observability.Definitions`).

  ## Why reasons are categorized, not raw strings

  Prometheus label values are indexed — one time series per unique
  combination of label values. If `reason:` metadata were the raw error
  string (which might embed a booking id, a timestamp, or file path), every
  failure would create a *new* Prometheus time series forever, silently
  leaking memory (this is the classic "unbounded cardinality" mistake).
  Callers are expected to pass a small, fixed atom (`:invalid_json`,
  `:missing_fields`, `:payment_declined`, ...) — see each pipeline's
  `reason_category/1` helper.
  """

  @doc "Call after a booking is validated, stored, and published successfully."
  def booking_created do
    :telemetry.execute([:hotel_bookings, :booking, :created], %{count: 1}, %{})
  end

  @doc """
  Call when a booking was stored locally but Kafka publish failed.
  `reason` must be a bounded atom (e.g. `:client_down`), not a raw error term.
  """
  def booking_publish_failed(reason) when is_atom(reason) do
    :telemetry.execute(
      [:hotel_bookings, :booking, :publish_failed],
      %{count: 1},
      %{reason: reason}
    )
  end

  @doc """
  Call after a consumer pipeline successfully simulates payment for a
  booking. `broker` identifies which pipeline handled it (`:kafka`,
  `:rabbitmq`, or `:sqs`) so the same dashboard can compare all three.
  """
  def payment_processed(broker) when broker in [:kafka, :rabbitmq, :sqs] do
    :telemetry.execute([:hotel_bookings, :payment, :processed], %{count: 1}, %{broker: broker})
  end

  @doc """
  Call when a consumer pipeline rejects a message. `reason` must be a
  bounded atom (see moduledoc) — use each pipeline's `reason_category/1`.
  """
  def payment_failed(broker, reason)
      when broker in [:kafka, :rabbitmq, :sqs] and is_atom(reason) do
    :telemetry.execute(
      [:hotel_bookings, :payment, :failed],
      %{count: 1},
      %{broker: broker, reason: reason}
    )
  end
end
