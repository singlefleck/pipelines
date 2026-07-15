defmodule Pipelines.Producers.SimpleQueue do
  @moduledoc false

  use GenStage

  require Logger

  def start_link(opts) do
    GenStage.start_link(__MODULE__, opts)
  end

  @impl true
  def init(_opts) do
    {:producer, %{demand: 0, counter: 0}}
  end

  @impl true
  def handle_demand(demand, state) when demand > 0 do
    Logger.info("SimpleQueue received demand for #{demand} messages")

    {messages, counter} = generate_messages(demand, state.counter)

    {:noreply, messages, %{state | counter: counter, demand: state.demand + demand}}
  end

  defp generate_messages(demand, counter) do
    messages =
      for n <- (counter + 1)..(counter + demand) do
        %Broadway.Message{
          data: "message_#{n}",
          acknowledger: Broadway.NoopAcknowledger.init()
        }
      end

    {messages, counter + demand}
  end
end
