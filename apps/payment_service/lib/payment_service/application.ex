defmodule PaymentService.Application do
  @moduledoc """
  Boots the payment_service app.

  ## Why this module exists

  The only thing this app does is run `PaymentService.Pipeline`, so this
  supervisor's job is simple: start that one Broadway pipeline and let its
  own internal supervision tree (producer/processor/batcher stages) take
  over from there. If the pipeline crashes, `one_for_one` restarts it,
  which causes BroadwayKafka to rejoin the consumer group and resume from
  the last committed offset.

  ## Supervision tree

      PaymentService.Supervisor (one_for_one)
      └── PaymentService.Pipeline (Broadway supervisor)
          ├── producer stage(s)      — BroadwayKafka.Producer
          ├── processor stage(s)     — handle_message/3
          └── batcher stage(s)       — handle_batch/4
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      PaymentService.Pipeline
    ]

    opts = [strategy: :one_for_one, name: PaymentService.Supervisor]
    Supervisor.start_link(children, opts)
  end
end
