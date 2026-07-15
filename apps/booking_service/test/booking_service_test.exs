defmodule BookingServiceTest do
  use ExUnit.Case
  doctest BookingService

  test "greets the world" do
    assert BookingService.hello() == :world
  end
end
