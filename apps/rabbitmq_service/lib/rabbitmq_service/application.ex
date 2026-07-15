defmodule RabbitmqService.Application do
  @moduledoc """
  Boots the rabbitmq_service app.

  ## Why this module exists

  Starts `RabbitmqService.Pipeline`, the only process this app runs. If the
  AMQP connection drops, `BroadwayRabbitMQ.Producer` handles reconnecting
  internally; if the whole pipeline supervisor crashes, this `one_for_one`
  supervisor restarts it from scratch.

  ## Supervision tree

      RabbitmqService.Supervisor (one_for_one)
      └── RabbitmqService.Pipeline (Broadway supervisor)
          ├── producer stage(s)   — BroadwayRabbitMQ.Producer
          ├── processor stage(s)  — handle_message/3
          └── batcher stage(s)    — handle_batch/4
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      RabbitmqService.Pipeline
    ]

    opts = [strategy: :one_for_one, name: RabbitmqService.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
