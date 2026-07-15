defmodule BookingService.Booking do
  @moduledoc """
  Represents a single hotel booking and knows how to validate raw
  attributes into a well-formed struct.

  ## Why this module exists

  Both `BookingService.Store` (persistence) and `BookingService.KafkaProducer`
  (event publishing) need a *trustworthy* booking — one that's already been
  checked for required fields. Centralizing that check here means neither of
  those modules has to re-validate, and the JSON shape we publish to Kafka is
  guaranteed to match this struct's fields.
  """

  @enforce_keys [:booking_id, :customer, :hotel, :price, :status, :created_at]
  defstruct [:booking_id, :customer, :hotel, :price, :status, :created_at]

  @type t :: %__MODULE__{
          booking_id: pos_integer(),
          customer: String.t(),
          hotel: String.t(),
          price: number(),
          status: String.t(),
          created_at: String.t()
        }

  @required_fields [:customer, :hotel, :price]

  @doc """
  Builds a new booking from user-supplied attributes.

  Returns `{:ok, booking}` when `:customer`, `:hotel`, and `:price` are all
  present and `:price` is numeric. Otherwise returns `{:error, reason}` so the
  caller (`BookingService.create_booking/1`) can stop before touching the
  store or Kafka — we never want to persist or publish a half-formed booking.
  """
  @spec new(map()) :: {:ok, t()} | {:error, String.t()}
  def new(attrs) when is_map(attrs) do
    with :ok <- check_required(attrs),
         :ok <- check_price(attrs) do
      booking = %__MODULE__{
        booking_id: :erlang.unique_integer([:positive, :monotonic]),
        customer: attrs.customer,
        hotel: attrs.hotel,
        price: attrs.price,
        status: "created",
        created_at: DateTime.utc_now() |> DateTime.to_iso8601()
      }

      {:ok, booking}
    end
  end

  defp check_required(attrs) do
    missing = Enum.filter(@required_fields, fn field -> is_nil(Map.get(attrs, field)) end)

    if missing == [] do
      :ok
    else
      {:error, "missing required fields: #{inspect(missing)}"}
    end
  end

  defp check_price(%{price: price}) when is_number(price), do: :ok
  defp check_price(_attrs), do: {:error, "price must be a number"}

  @doc """
  Converts a booking into the exact JSON shape published to the
  `hotel-bookings` Kafka topic. Kept separate from `Jason.Encoder` so the
  wire format is an explicit, reviewable map rather than "whatever the struct
  happens to look like".
  """
  @spec to_event_map(t()) :: map()
  def to_event_map(%__MODULE__{} = booking) do
    %{
      booking_id: booking.booking_id,
      customer: booking.customer,
      hotel: booking.hotel,
      price: booking.price,
      status: booking.status,
      created_at: booking.created_at
    }
  end
end
