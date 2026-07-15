defmodule Pipelines.Pipeline.CsvProcessor do
  @moduledoc false

  use Broadway

  require Logger

  def start_link(opts) do
    Broadway.start_link(__MODULE__,
      name: __MODULE__,
      producer: [
        module: {Pipelines.Producers.CsvFileProducer, opts},
        concurrency: 1
      ],
      processors: [
        parse: [concurrency: 2, min_demand: 5, max_demand: 10],
        validate: [concurrency: 2, min_demand: 5, max_demand: 10],
        enrich: [concurrency: 2, min_demand: 5, max_demand: 10]
      ],
      batchers: [
        insert: [batch_size: 10, batch_timeout: 1000],
        failed: [batch_size: 10, batch_timeout: 1000]
      ]
    )
  end

  @impl true
  def handle_message(:parse, message, _context) do
    case String.split(String.trim(message.data), ",") do
      [name, email, age] ->
        Broadway.Message.update_data(message, fn _data -> {name, email, age} end)

      _other ->
        Broadway.Message.failed(message, "malformed row")
    end
  end

  def handle_message(:validate, message, _context) do
    {name, email, age} = message.data

    with true <- String.contains?(email, "@"),
         {age_int, ""} <- Integer.parse(age) do
      Broadway.Message.update_data(message, fn _data -> {name, email, age_int} end)
    else
      _ -> Broadway.Message.failed(message, "invalid email or age")
    end
  end

  def handle_message(:enrich, message, _context) do
    {name, email, age} = message.data

    enriched = %{
      name: name,
      email: email,
      age: age,
      imported_at: DateTime.utc_now(),
      status: :processed
    }

    message
    |> Broadway.Message.update_data(fn _data -> enriched end)
    |> Broadway.Message.put_batcher(:insert)
  end

  @impl true
  def handle_failed(messages, _context) do
    Enum.map(messages, &Broadway.Message.put_batcher(&1, :failed))
  end

  @impl true
  def handle_batch(:insert, messages, _batch_info, _context) do
    Logger.info("Inserting #{length(messages)} rows")

    Enum.each(messages, fn message ->
      Logger.info("Inserting row: #{inspect(message.data)}")
    end)

    messages
  end

  def handle_batch(:failed, messages, _batch_info, _context) do
    Logger.info("Failed #{length(messages)} rows")

    Enum.each(messages, fn message ->
      Logger.info("Failed row: #{inspect(message.data)} - #{inspect(message.status)}")
    end)

    messages
  end
end
