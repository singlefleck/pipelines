defmodule BookingService do
  @moduledoc """
  Public API for the booking_service app.

  ## Why this module exists

  Everything a caller (an HTTP controller, an IEx session, a test) needs to
  do with bookings goes through here. It's the one place that knows the
  full sequence: validate → persist → publish. Nothing outside this module
  should call `BookingService.Booking.new/1`, `BookingService.Store.put/1`,
  or `BookingService.KafkaProducer.publish/1` directly — that would spread
  the "how a booking gets created" logic across the codebase.

  ## Message flow starting point

  This is step one of the whole example:

      Customer -> BookingService.create_booking/1 -> Kafka -> payment_service

  Once `publish/1` returns, this app's job is done. It does not wait for
  payment_service to process the event — that's the point of using Kafka as
  the boundary between the two services: booking_service and payment_service
  never call each other directly and don't need to be online at the same
  moment.
  """

  require Logger

  alias BookingService.{Booking, KafkaProducer, Store}
  alias Observability.Events

  @doc """
  Creates a booking: validates `attrs`, stores it, and publishes a
  `hotel-bookings` Kafka event.

  Returns `{:ok, booking}` if all three steps succeed. Returns
  `{:error, reason}` if validation fails (nothing is stored or published) or
  if publishing to Kafka fails (the booking is still stored locally — in a
  production system you'd likely retry the publish or write it to an
  outbox table instead of losing the event).

  Either way, a `Observability.Events` call records the outcome so
  `hotel_bookings_booking_created_count` and
  `hotel_bookings_booking_publish_failed_count` on `/metrics` reflect what
  actually happened, distinct from the `{:ok, _} | {:error, _}` this
  function returns to its caller.
  """
  @spec create_booking(map()) :: {:ok, Booking.t()} | {:error, term()}
  def create_booking(attrs) when is_map(attrs) do
    with {:ok, booking} <- Booking.new(attrs),
         :ok <- Store.put(booking) do
      case KafkaProducer.publish(booking) do
        {:ok, _offset} ->
          Events.booking_created()
          Logger.info("Booking created: #{booking.booking_id} for #{booking.customer}")
          {:ok, booking}

        {:error, reason} ->
          Events.booking_publish_failed(publish_failure_category(reason))
          Logger.error("create_booking failed to publish: #{inspect(reason)}")
          {:error, reason}
      end
    else
      {:error, reason} ->
        Logger.error("create_booking failed: #{inspect(reason)}")
        {:error, reason}
    end
  end

  # Collapses brod's raw error shapes (which can embed hostnames, stack
  # traces, etc.) into a small fixed set of atoms safe to use as a
  # Prometheus label — see Observability.Events moduledoc for why this matters.
  defp publish_failure_category(:client_down), do: :client_down
  defp publish_failure_category(reason) when is_atom(reason), do: reason
  defp publish_failure_category(_reason), do: :unknown

  @doc "Fetches a previously created booking by id, or `nil` if unknown."
  @spec get_booking(pos_integer()) :: Booking.t() | nil
  def get_booking(booking_id), do: Store.get(booking_id)

  @doc "Lists every booking created so far (newest first)."
  @spec list_bookings() :: [Booking.t()]
  def list_bookings, do: Store.all()
end
