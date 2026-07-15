defmodule PaymentService.Pipeline do
  @moduledoc """
  Broadway pipeline that consumes booking events from the `hotel-bookings`
  Kafka topic and "processes payment" for each one.

  ## Why this module exists

  This is payment_service's entire job: read events booking_service
  published, decode them, and act on them. Broadway is used instead of a
  hand-rolled Kafka consumer loop because it gives us, for free: backpressure
  (we only pull as many messages as we can currently handle), concurrent
  processing, batching, and automatic offset commits/acknowledgement once a
  message is processed.

  ## How it communicates with Kafka

  The `producer` option below is `BroadwayKafka.Producer`, which itself uses
  `:brod` to join a Kafka consumer group (`kafka_group_id`), subscribes to
  `hotel-bookings`, and turns each Kafka record into a `%Broadway.Message{}`
  whose `data` is the raw message value (our JSON string). Broadway commits
  offsets back to Kafka automatically as messages are successfully
  acknowledged, so if this app restarts, it resumes from where it left off
  instead of reprocessing everything.

  ## Which process owns what

  Broadway starts one process per configured producer/processor/batcher
  slot, all supervised under this pipeline's own supervisor (registered as
  `__MODULE__`). `BookingService` and `PaymentService` never talk to each
  other's processes directly — Kafka is the only shared state between them.
  """

  use Broadway

  require Logger

  alias Broadway.Message
  alias PaymentService.PaymentProcessor
  alias Observability.Events

  @required_fields ~w(booking_id customer hotel price)

  @doc """
  Starts the pipeline. Reads Kafka connection details from application
  config (`config/config.exs`) rather than hardcoding them here, so the
  same code can point at different clusters/topics per environment.
  """
  def start_link(_opts) do
    hosts = Application.fetch_env!(:payment_service, :kafka_hosts)
    topic = Application.fetch_env!(:payment_service, :kafka_topic)
    group_id = Application.fetch_env!(:payment_service, :kafka_group_id)

    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {BroadwayKafka.Producer,
           [
             hosts: hosts,
             group_id: group_id,
             topics: [topic],
             # A brand-new consumer group with no committed offsets starts
             # from the beginning of the topic instead of only seeing
             # messages produced after it joins.
             offset_reset_policy: :earliest
           ]},
        # BroadwayKafka manages one GenStage producer per Kafka partition
        # internally; this concurrency setting controls how many of those
        # BroadwayKafka manages concurrently within this node.
        concurrency: 1
      ],
      processors: [
        # A single unnamed ("default") processor stage — every message
        # goes through the same `handle_message/3` clause. min/max_demand
        # control how many messages this stage asks Kafka for at once.
        default: [concurrency: 4, min_demand: 5, max_demand: 10]
      ],
      batchers: [
        # Successfully processed payments.
        default: [batch_size: 10, batch_timeout: 1_000],
        # Anything that failed JSON decoding, validation, or payment.
        failed: [batch_size: 10, batch_timeout: 1_000]
      ]
    )
  end

  @doc """
  Runs once per Kafka message, potentially concurrently across up to 4
  processes (per the `concurrency: 4` above). Three things can go wrong
  here, each handled explicitly:

  1. **Invalid JSON** — `Jason.decode/1` fails, e.g. a producer bug sent a
     malformed payload.
  2. **Missing required fields** — the JSON decoded fine but doesn't look
     like a booking (e.g. missing `price`).
  3. **Failed payment** — `PaymentProcessor.charge/1` rejects it (simulated
     decline).

  Any of these calls `Broadway.Message.failed/2`, which marks the message
  as failed *without raising* — Broadway still acknowledges the Kafka offset
  (so we don't reprocess it forever) but routes it to `handle_failed/2`
  instead of continuing normally.

  Either way, a `Observability.Events` call fires so `/metrics` reflects payment
  outcomes tagged `broker: "kafka"` — the same event names `rabbitmq_service`
  and `sqs_service` use with their own broker tag, so one Grafana panel can
  compare all three transports.
  """
  @impl true
  def handle_message(_processor, %Message{data: data} = message, _context) do
    Logger.info("Kafka received booking event: #{data}")

    with {:ok, decoded} <- decode(data),
         :ok <- validate(decoded),
         {:ok, processed} <- PaymentProcessor.charge(decoded) do
      Logger.info("Decoded booking #{processed["booking_id"]}")
      Logger.info("Payment completed for booking #{processed["booking_id"]}")
      Events.payment_processed(:kafka)
      Message.update_data(message, fn _ -> processed end)
    else
      {:error, reason} ->
        Events.payment_failed(:kafka, reason_category(reason))
        Message.failed(message, reason)
    end
  end

  defp decode(data) do
    case Jason.decode(data) do
      {:ok, decoded} -> {:ok, decoded}
      {:error, reason} -> {:error, "invalid JSON: #{inspect(reason)}"}
    end
  end

  defp validate(decoded) do
    missing = Enum.filter(@required_fields, fn field -> is_nil(decoded[field]) end)

    if missing == [] do
      :ok
    else
      {:error, "missing required fields: #{inspect(missing)}"}
    end
  end

  # Collapses the human-readable error strings above into a small fixed
  # set of atoms safe to use as a Prometheus label — see Observability.Events
  # moduledoc for why raw error strings would be a cardinality leak.
  defp reason_category("invalid JSON" <> _), do: :invalid_json
  defp reason_category("missing required fields" <> _), do: :missing_fields
  defp reason_category("payment declined" <> _), do: :payment_declined
  defp reason_category(_reason), do: :unknown

  @doc """
  Broadway calls this once per message that `handle_message/3` marked
  failed, giving us a chance to route it somewhere specific (here, the
  `:failed` batcher) instead of it silently vanishing. In a production
  system this is where you'd publish to a dead-letter topic.
  """
  @impl true
  def handle_failed(messages, _context) do
    Enum.map(messages, &Message.put_batcher(&1, :failed))
  end

  @doc """
  Runs once per accumulated batch (every 10 messages, or every 1 second,
  whichever comes first — see `batch_size`/`batch_timeout` above).
  `batch_info.batcher` tells us which batcher this batch came from.
  """
  @impl true
  def handle_batch(:default, messages, _batch_info, _context) do
    Logger.info("Payment batch completed: #{length(messages)} booking(s) charged")
    messages
  end

  def handle_batch(:failed, messages, _batch_info, _context) do
    Logger.warning("Failed batch: #{length(messages)} booking(s) rejected")

    Enum.each(messages, fn message ->
      Logger.warning("Rejected: #{inspect(message.data)} — #{inspect(message.status)}")
    end)

    messages
  end
end
