defmodule JobQueue.QueueCase do
  @moduledoc """
  Společný základ testů: každý test dostane vlastní instanci fronty
  (vlastní jméno a vlastní adresář s DETS), takže testy můžou běžet souběžně.
  """

  use ExUnit.CaseTemplate

  alias JobQueue.Telemetry

  using do
    quote do
      import JobQueue.QueueCase
    end
  end

  setup context do
    dir = Path.join(System.tmp_dir!(), "job_queue_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf!(dir) end)
    # Jméno testu je atom, který už existuje – nevyrábíme nové atomy.
    {:ok, queue: context.test, dir: dir}
  end

  @doc "Spustí instanci fronty pod supervizorem testu."
  def start_queue(queue, dir, opts \\ []) do
    defaults = [
      name: queue,
      data_dir: dir,
      concurrency: 4,
      backoff: [base_ms: 10, max_ms: 1_000, jitter: 0.0]
    ]

    start_supervised!({JobQueue, Keyword.merge(defaults, opts)})
  end

  @doc "Opakovaně volá `fun`, dokud nevrátí pravdivou hodnotu (nebo vyprší čas)."
  def eventually(fun, timeout \\ 3_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    poll(fun, deadline)
  end

  defp poll(fun, deadline) do
    case fun.() do
      result when result in [nil, false] ->
        if System.monotonic_time(:millisecond) > deadline do
          flunk("podmínka nebyla splněna včas")
        else
          Process.sleep(10)
          poll(fun, deadline)
        end

      result ->
        result
    end
  end

  @doc "Počká, až bude úloha v daném stavu, a vrátí ji."
  def await_state(queue, id, state, timeout \\ 3_000) do
    eventually(
      fn ->
        case JobQueue.get(id, queue) do
          {:ok, %{state: ^state} = job} -> job
          _other -> nil
        end
      end,
      timeout
    )
  end

  @doc "Přeposílá telemetry eventy dané instance do testovacího procesu."
  def attach_telemetry(queue) do
    test = self()
    handler = "test-#{inspect(queue)}-#{System.unique_integer([:positive])}"

    :telemetry.attach_many(
      handler,
      Telemetry.events(),
      fn event, measurements, meta, _config ->
        if meta.queue == queue, do: send(test, {:telemetry, event, measurements, meta})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)
  end
end
