defmodule BookingService.Application do
  @moduledoc """
  Boots the booking_service app.

  ## Why this module exists

  This is the single entry point OTP calls when the app starts. Its job is
  to (1) start the ETS-backed booking store as a supervised process and
  (2) connect the `:brod` Kafka client *once*, up front, so every call to
  `BookingService.create_booking/1` afterwards can reuse an already-open
  connection instead of connecting per-request.

  ## Supervision tree

      BookingService.Supervisor (one_for_one)
      └── BookingService.Store (GenServer owning the ETS table)

  `:brod`'s own client/producer processes are started separately via
  `BookingService.KafkaProducer.ensure_started/0` — they're supervised by
  brod's own application, not by us, so they aren't listed as children here.
  """

  use Application

  require Logger

  @impl true
  def start(_type, _args) do
    children = [
      BookingService.Store
    ]

    opts = [strategy: :one_for_one, name: BookingService.Supervisor]
    result = Supervisor.start_link(children, opts)

    BookingService.KafkaProducer.ensure_started()
    Logger.info("BookingService application started")

    result
  end
end
