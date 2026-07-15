defmodule SqsServiceTest do
  use ExUnit.Case
  doctest SqsService

  test "greets the world" do
    assert SqsService.hello() == :world
  end
end
