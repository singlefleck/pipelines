defmodule SqsService.Application do
  @moduledoc """
  Boots the sqs_service app.

  ## Why this module exists

  Starts `SqsService.Pipeline`, the only process this app runs. Unlike
  Kafka/RabbitMQ, there's no persistent connection for AWS to drop —
  `BroadwaySQS.Producer` just makes HTTP `ReceiveMessage` calls on its own
  schedule — so `one_for_one` here mainly protects against the pipeline
  crashing on a malformed AWS response or transient network error.

  ## Supervision tree

      SqsService.Supervisor (one_for_one)
      └── SqsService.Pipeline (Broadway supervisor)
          ├── producer stage(s)   — BroadwaySQS.Producer
          ├── processor stage(s)  — handle_message/3
          └── batcher stage(s)    — handle_batch/4
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      SqsService.Pipeline
    ]

    opts = [strategy: :one_for_one, name: SqsService.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
