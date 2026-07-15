defmodule ObservabilityTest do
  use ExUnit.Case

  test "metrics/0 returns a non-empty metric list" do
    assert [_ | _] = Observability.Definitions.metrics()
  end
end
