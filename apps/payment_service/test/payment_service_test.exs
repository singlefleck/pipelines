defmodule PaymentServiceTest do
  use ExUnit.Case
  doctest PaymentService

  test "greets the world" do
    assert PaymentService.hello() == :world
  end
end
