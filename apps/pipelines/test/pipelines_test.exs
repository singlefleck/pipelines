defmodule PipelinesTest do
  use ExUnit.Case
  doctest Pipelines

  test "greets the world" do
    assert Pipelines.hello() == :world
  end
end
