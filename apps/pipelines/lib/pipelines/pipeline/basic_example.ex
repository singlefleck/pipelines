defmodule Pipelines.Pipeline.BasicExample do
  @moduledoc false

  use Broadway

  require Logger

  def start_link(_opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module: {Pipelines.Producers.SimpleQueue, []},
        concurrency: 1
      ],
      processors: [
        default: [concurrency: 2, min_demand: 5, max_demand: 10]
      ],
      batchers: [
        default: [batch_size: 10, batch_timeout: 1000]
      ]
    )
  end

  @impl true
  def handle_message(_processor, message, _context) do
    Logger.info("Processing message: #{inspect(message.data)}")

    transformed =
      message.data
      |> String.trim()
      |> String.upcase()

    Broadway.Message.update_data(message, fn _data -> transformed end)
  end

  @impl true
  def handle_batch(_batcher, messages, _batch_info, _context) do
    Logger.info("Handling batch of #{length(messages)} messages")

    Enum.each(messages, fn message ->
      Logger.info("Batch message: #{inspect(message.data)}")
    end)

    messages
  end
end
