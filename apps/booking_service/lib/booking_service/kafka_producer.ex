defmodule BookingService.KafkaProducer do
  @moduledoc """
  Thin wrapper around `:brod` (the Erlang/Elixir Kafka client) that publishes
  booking events to the `hotel-bookings` topic.

  ## Why this module exists

  `BookingService.create_booking/1` shouldn't know anything about Kafka wire
  protocol details, client ids, or partition selection — it just wants to say
  "publish this booking". This module is the single place that talks to
  `:brod`, so if we ever swap Kafka clients or add retry/backoff logic, only
  this file changes.

  ## How it communicates with Kafka

  `:brod` maintains its own supervised connection pool per "client id". We
  start one named client (`:booking_kafka_client`) when the application boots
  (see `BookingService.Application`) and start a producer for our topic
  against that client. Every call to `publish/1` then reuses that existing
  connection instead of opening a new TCP connection per booking.

  ## Which process owns what

  `:brod` spawns its own supervision tree under the client id we give it —
  we don't supervise those processes directly. `ensure_started/0` is called
  once from `BookingService.Application.start/2`; `publish/1` is called from
  whatever process calls `BookingService.create_booking/1` (it's a synchronous
  produce, not a GenServer call into this module).
  """

  require Logger

  @client_id :booking_kafka_client

  @doc """
  Starts the named `:brod` client and a producer for the configured topic.

  Called once at application boot. If Kafka is unreachable at boot time,
  `:brod.start_client/3` returns an error — we log it and let the
  application continue starting rather than crashing the whole app, since
  `create_booking/1` can still be exercised (it'll just fail to publish,
  which is handled in `publish/1`).
  """
  @spec ensure_started() :: :ok
  def ensure_started do
    hosts = Application.fetch_env!(:booking_service, :kafka_hosts)
    topic = Application.fetch_env!(:booking_service, :kafka_topic)

    endpoints = Enum.map(hosts, fn {host, port} -> {to_charlist(host), port} end)

    case :brod.start_client(endpoints, @client_id, auto_start_producers: false) do
      :ok ->
        start_producer(topic)

      {:error, {:already_started, _pid}} ->
        start_producer(topic)

      {:error, reason} ->
        Logger.error("Could not connect to Kafka at #{inspect(hosts)}: #{inspect(reason)}")
        :ok
    end
  end

  defp start_producer(topic) do
    case :brod.start_producer(@client_id, topic, []) do
      :ok -> Logger.info("Kafka producer ready for topic #{inspect(topic)}")
      {:error, {:already_started, _pid}} -> :ok
      {:error, reason} -> Logger.error("Could not start Kafka producer: #{inspect(reason)}")
    end

    :ok
  end

  @doc """
  Publishes a booking as a JSON event to the `hotel-bookings` topic.

  The booking's id is used as the Kafka message key, which keeps all events
  for the same booking on the same partition (useful if you later add
  "booking cancelled" or "booking updated" events and need ordering per
  booking). Returns `{:ok, offset}` on success, `{:error, reason}` if Kafka
  is unreachable or the produce call otherwise fails — callers decide what
  to do (this example just logs and returns the error up to the caller).
  """
  @spec publish(BookingService.Booking.t()) :: {:ok, integer()} | {:error, term()}
  def publish(%BookingService.Booking{} = booking) do
    topic = Application.fetch_env!(:booking_service, :kafka_topic)
    key = Integer.to_string(booking.booking_id)
    value = booking |> BookingService.Booking.to_event_map() |> Jason.encode!()

    Logger.info("Publishing booking #{booking.booking_id} to topic #{topic}")

    case :brod.produce_sync_offset(@client_id, topic, 0, key, value) do
      {:ok, offset} ->
        Logger.info("Kafka accepted booking #{booking.booking_id} at offset #{offset}")
        {:ok, offset}

      {:error, reason} ->
        Logger.error("Failed to publish booking #{booking.booking_id}: #{inspect(reason)}")
        {:error, reason}
    end
  rescue
    # :brod raises if the client isn't connected at all (e.g. Kafka was
    # never reachable). We turn that into the same {:error, reason} shape
    # so BookingService.create_booking/1 has one error path to handle.
    error -> {:error, error}
  end
end
