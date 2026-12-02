defmodule JobQueue.Workers.Sleep do
  @moduledoc """
  Ukázkový worker: chvíli „pracuje“ (`args["ms"]`, výchozí 100 ms, nejvýš minutu).
  Hodí se na vyzkoušení timeoutu.
  """
  @behaviour JobQueue.Worker

  @impl true
  def perform(%JobQueue.Job{args: args}) do
    ms =
      case Map.get(args, "ms", 100) do
        ms when is_integer(ms) -> ms |> max(0) |> min(60_000)
        _other -> 100
      end

    Process.sleep(ms)
    {:ok, ms}
  end
end
