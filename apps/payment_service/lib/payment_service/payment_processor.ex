defmodule PaymentService.PaymentProcessor do
  @moduledoc """
  Simulates charging a customer for a validated booking.

  ## Why this module exists

  `PaymentService.Pipeline.handle_message/3` already has enough
  responsibility decoding JSON and checking required fields — actually
  "processing the payment" is a distinct concern (in a real system this
  would call out to Stripe/Adyen/etc, with its own retries and error codes).
  Keeping it in its own module means the Broadway pipeline module stays
  focused on *routing* messages, not on payment-gateway details.
  """

  require Logger

  @doc """
  "Charges" the booking's price. Deliberately fails for prices over 100,000
  so the example has a concrete way to demonstrate the failed-payment path
  without needing a real flaky payment gateway.

  Returns `{:ok, booking}` or `{:error, reason}`.
  """
  @spec charge(map()) :: {:ok, map()} | {:error, String.t()}
  def charge(%{"price" => price, "booking_id" => booking_id} = booking) do
    Logger.info("Processing payment for booking #{booking_id} (#{price})")

    if price > 100_000 do
      {:error, "payment declined: amount #{price} exceeds allowed limit"}
    else
      {:ok, booking}
    end
  end
end
