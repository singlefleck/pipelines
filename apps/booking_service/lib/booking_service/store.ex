defmodule BookingService.Store do
  @moduledoc """
  In-memory booking storage backed by ETS.

  ## Why this module exists

  The example needs somewhere to keep bookings without standing up a real
  database. ETS gives us a shared, concurrent-read table that survives for
  the life of the application. Wrapping it in a GenServer means the table is
  owned by a single supervised process — if that process crashes, the
  supervisor restarts it and the table is recreated cleanly (acceptable for
  a demo; a real system would use Postgres/Mnesia with actual durability).

  ## Which process owns what

  This GenServer process is the *owner* of the ETS table (required so the
  table is destroyed/recreated on restart rather than orphaned). Reads
  (`get/1`, `all/0`) go straight to the ETS table from the calling process —
  no GenServer round-trip needed, since ETS supports concurrent reads.
  Writes (`put/1`) go through the GenServer to serialize inserts.
  """

  use GenServer

  require Logger

  @table :booking_service_bookings

  # --- Client API ---

  def start_link(_opts) do
    GenServer.start_link(__MODULE__, [], name: __MODULE__)
  end

  @doc "Persists a booking. Always succeeds for this in-memory example."
  @spec put(BookingService.Booking.t()) :: :ok
  def put(%BookingService.Booking{} = booking) do
    GenServer.call(__MODULE__, {:put, booking})
  end

  @doc "Looks up a booking by id. Returns `nil` if not found."
  @spec get(pos_integer()) :: BookingService.Booking.t() | nil
  def get(booking_id) do
    case :ets.lookup(@table, booking_id) do
      [{^booking_id, booking}] -> booking
      [] -> nil
    end
  end

  @doc "Returns every booking currently stored, newest first."
  @spec all() :: [BookingService.Booking.t()]
  def all do
    @table
    |> :ets.tab2list()
    |> Enum.map(fn {_id, booking} -> booking end)
    |> Enum.sort_by(& &1.booking_id, :desc)
  end

  # --- Server callbacks ---

  @impl true
  def init(_state) do
    table = :ets.new(@table, [:named_table, :set, :public, read_concurrency: true])
    Logger.info("BookingService.Store: ETS table #{inspect(table)} ready")
    {:ok, %{}}
  end

  @impl true
  def handle_call({:put, booking}, _from, state) do
    :ets.insert(@table, {booking.booking_id, booking})
    {:reply, :ok, state}
  end
end
