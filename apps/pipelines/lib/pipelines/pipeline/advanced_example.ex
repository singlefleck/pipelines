defmodule Pipelines.Pipeline.AdvancedExample do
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
        validate: [concurrency: 2, min_demand: 5, max_demand: 10],
        transform: [concurrency: 2, min_demand: 5, max_demand: 10]
      ],
      batchers: [
        success: [batch_size: 10, batch_timeout: 1000],
        failed: [batch_size: 10, batch_timeout: 1000]
      ]
    )
  end

  @impl true
  def handle_message(:validate, message, _context) do
    if String.trim(message.data) == "" do
      Broadway.Message.failed(message, "empty message")
    else
      message
    end
  end

  def handle_message(:transform, message, _context) do
    transformed = "PROCESSED: " <> String.upcase(message.data)
    Broadway.Message.update_data(message, fn _data -> transformed end)
  end

  @impl true
  def handle_failed(messages, _context) do
    Enum.map(messages, &Broadway.Message.put_batcher(&1, :failed))
  end

  @impl true
  def handle_batch(:success, messages, _batch_info, _context) do
    Logger.info("Successful batch of #{length(messages)} messages")
    messages
  end

  def handle_batch(:failed, messages, _batch_info, _context) do
    Logger.info("Failed batch of #{length(messages)} messages")
    messages
  end
end
