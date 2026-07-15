defmodule Pipelines.Producers.CsvFileProducer do
  @moduledoc false

  use GenStage

  require Logger

  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  @impl true
  def init(opts) do
    file_path = Keyword.fetch!(opts, :file)
    {:ok, file} = File.open(file_path, [:read, :utf8])

    {:producer, %{file: file, demand: 0, file_path: file_path}}
  end

  @impl true
  def handle_demand(demand, state) when demand > 0 do
    {messages, remaining} = read_lines(state.file, demand, [])

    {:noreply, messages, %{state | demand: state.demand + demand - remaining}}
  end

  defp read_lines(_file, 0, acc), do: {Enum.reverse(acc), 0}

  defp read_lines(file, demand, acc) do
    case IO.read(file, :line) do
      :eof ->
        {Enum.reverse(acc), demand}

      {:error, _reason} ->
        {Enum.reverse(acc), demand}

      line ->
        message = %Broadway.Message{
          data: line,
          acknowledger: Broadway.NoopAcknowledger.init()
        }

        read_lines(file, demand - 1, [message | acc])
    end
  end

  @impl true
  def terminate(_reason, state) do
    File.close(state.file)
    Logger.info("Closed CSV file: #{state.file_path}")
    :ok
  end
end
