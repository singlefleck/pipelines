defmodule RabbitmqService.Pipeline do
  @moduledoc """
  Broadway pipeline that consumes booking events from a RabbitMQ queue.

  ## Why this module exists

  This is the RabbitMQ counterpart to `PaymentService.Pipeline` (which reads
  the same kind of event from Kafka). Comparing the two side by side is the
  point of this app: the *shape* of a Broadway pipeline barely changes
  between brokers — only the `producer` module and its options do.

  ## How it communicates with RabbitMQ

  The `producer` option below is `BroadwayRabbitMQ.Producer`, which opens an
  AMQP connection/channel (via the `amqp` library, pulled in transitively by
  `broadway_rabbitmq`) and subscribes to the configured queue. RabbitMQ
  pushes messages to us as they arrive (unlike Kafka's poll-based consumer
  groups) but Broadway still applies the same backpressure: it only tells
  RabbitMQ it's ready for more via AMQP's QoS/prefetch mechanism once a
  processor stage has capacity.

  Message acknowledgement is automatic: Broadway acks the AMQP delivery tag
  after a message is successfully processed (or explicitly nacks/requeues on
  `Broadway.Message.failed/2`, depending on `on_failure` config), which is
  why we never touch delivery tags directly in `handle_message/3`.

  ## Which process owns what

  Broadway starts one process per producer/processor/batcher slot, all
  supervised under this pipeline's own supervisor. The AMQP connection
  itself is owned and supervised by `BroadwayRabbitMQ.Producer`'s internal
  processes, not by application code.
  """

  use Broadway

  require Logger

  alias Broadway.Message
  alias Observability.Events

  @required_fields ~w(booking_id customer hotel price)

  @doc """
  Starts the pipeline. Connection details come from application config
  (`config/config.exs`) — see `:rabbitmq_service, :amqp_url` and
  `:rabbitmq_service, :queue`.
  """
  def start_link(_opts) do
    amqp_url = Application.fetch_env!(:rabbitmq_service, :amqp_url)
    queue = Application.fetch_env!(:rabbitmq_service, :queue)

    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {BroadwayRabbitMQ.Producer,
           queue: queue,
           connection: amqp_url,
           qos: [
             # Prefetch count: how many unacked messages RabbitMQ will push
             # to us before waiting for acks. This is RabbitMQ's equivalent
             # of Kafka's min_demand/max_demand — it caps how much work is
             # in flight at once.
             prefetch_count: 10
           ],
           # A message marked failed (bad JSON, missing fields) goes back
           # on the queue for redelivery rather than being silently dropped
           # — same "don't lose data" intent as the Kafka/SQS dead-letter
           # handling above, just via AMQP's native requeue instead.
           on_failure: :reject_and_requeue},
        concurrency: 1
      ],
      processors: [
        default: [concurrency: 4, min_demand: 5, max_demand: 10]
      ],
      batchers: [
        default: [batch_size: 10, batch_timeout: 1_000],
        failed: [batch_size: 10, batch_timeout: 1_000]
      ]
    )
  end

  @doc """
  Runs once per RabbitMQ message. Same three failure modes as the Kafka
  pipeline (invalid JSON, missing fields, failed payment) so the two are
  directly comparable — only the transport underneath differs.
  """
  @impl true
  def handle_message(_processor, %Message{data: data} = message, _context) do
    Logger.info("RabbitMQ received booking event: #{data}")

    with {:ok, decoded} <- decode(data),
         :ok <- validate(decoded) do
      Logger.info("Decoded booking #{decoded["booking_id"]}")
      Logger.info("Payment completed for booking #{decoded["booking_id"]}")
      Events.payment_processed(:rabbitmq)
      Message.update_data(message, fn _ -> decoded end)
    else
      {:error, reason} ->
        Events.payment_failed(:rabbitmq, reason_category(reason))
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

  defp reason_category("invalid JSON" <> _), do: :invalid_json
  defp reason_category("missing required fields" <> _), do: :missing_fields
  defp reason_category(_reason), do: :unknown

  @doc """
  Routes any failed message (bad JSON, missing fields) to the `:failed`
  batcher instead of the default one.
  """
  @impl true
  def handle_failed(messages, _context) do
    Enum.map(messages, &Message.put_batcher(&1, :failed))
  end

  @impl true
  def handle_batch(:default, messages, _batch_info, _context) do
    Logger.info("RabbitMQ batch completed: #{length(messages)} booking(s) processed")
    messages
  end

  def handle_batch(:failed, messages, _batch_info, _context) do
    Logger.warning("RabbitMQ failed batch: #{length(messages)} message(s) rejected")

    Enum.each(messages, fn message ->
      Logger.warning("Rejected: #{inspect(message.data)} — #{inspect(message.status)}")
    end)

    messages
  end
end
