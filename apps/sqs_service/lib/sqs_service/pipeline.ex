defmodule SqsService.Pipeline do
  @moduledoc """
  Broadway pipeline that consumes booking events from an Amazon SQS queue.

  ## Why this module exists

  This is the SQS counterpart to `PaymentService.Pipeline` (Kafka) and
  `RabbitmqService.Pipeline` (RabbitMQ) — three brokers, the same
  `handle_message/3` / `handle_batch/4` shape. SQS is the odd one out
  architecturally: it's a managed, poll-based queue (no persistent
  connection or consumer-group protocol), so `BroadwaySQS.Producer` works by
  repeatedly calling the `ReceiveMessage` API instead of maintaining a
  socket like Kafka/RabbitMQ do.

  ## How it communicates with SQS

  `BroadwaySQS.Producer` uses `ExAws.SQS` (via the `ex_aws`/`ex_aws_sqs`
  libraries) to long-poll `ReceiveMessage` against the configured queue URL.
  "Long-poll" means each request waits up to `wait_time_seconds` for
  messages to arrive rather than immediately returning empty — this is what
  keeps polling cheap instead of hammering the AWS API every few
  milliseconds. Once a message is successfully processed, Broadway calls
  `DeleteMessage` for us automatically (that's SQS's version of "ack" — an
  un-deleted message becomes visible again after its visibility timeout and
  gets redelivered).

  ## Which process owns what

  Same pattern as the other two: Broadway owns one process per
  producer/processor/batcher slot under this pipeline's supervisor. AWS
  credentials/config live in `ExAws`'s own config, not in this module.
  """

  use Broadway

  require Logger

  alias Broadway.Message
  alias Observability.Events

  @required_fields ~w(booking_id customer hotel price)

  @doc """
  Starts the pipeline. The queue URL comes from application config
  (`config/config.exs` — see `:sqs_service, :queue_url`), since it's
  account/region-specific and shouldn't be hardcoded.
  """
  def start_link(_opts) do
    queue_url = Application.fetch_env!(:sqs_service, :queue_url)

    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module:
          {BroadwaySQS.Producer,
           queue_url: queue_url,
           # Long-poll for up to 10s instead of returning immediately —
           # cuts down on empty ReceiveMessage calls when the queue is idle.
           wait_time_seconds: 10,
           # SQS's own cap: at most 10 messages per ReceiveMessage call.
           max_number_of_messages: 10},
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
  Runs once per SQS message. Identical validation logic to the Kafka and
  RabbitMQ pipelines — the point is that broker choice doesn't change your
  business logic, only the producer wiring in `start_link/1`.
  """
  @impl true
  def handle_message(_processor, %Message{data: data} = message, _context) do
    Logger.info("SQS received booking event: #{data}")

    with {:ok, decoded} <- decode(data),
         :ok <- validate(decoded) do
      Logger.info("Decoded booking #{decoded["booking_id"]}")
      Logger.info("Payment completed for booking #{decoded["booking_id"]}")
      Events.payment_processed(:sqs)
      Message.update_data(message, fn _ -> decoded end)
    else
      {:error, reason} ->
        Events.payment_failed(:sqs, reason_category(reason))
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
  Failed messages (bad JSON, missing fields) route to the `:failed` batcher.
  Note SQS still deletes these from the queue once acked here — for a real
  dead-letter setup you'd configure a Redrive Policy on the source queue
  instead of relying on this callback alone.
  """
  @impl true
  def handle_failed(messages, _context) do
    Enum.map(messages, &Message.put_batcher(&1, :failed))
  end

  @impl true
  def handle_batch(:default, messages, _batch_info, _context) do
    Logger.info("SQS batch completed: #{length(messages)} booking(s) processed")
    messages
  end

  def handle_batch(:failed, messages, _batch_info, _context) do
    Logger.warning("SQS failed batch: #{length(messages)} message(s) rejected")

    Enum.each(messages, fn message ->
      Logger.warning("Rejected: #{inspect(message.data)} — #{inspect(message.status)}")
    end)

    messages
  end
end
