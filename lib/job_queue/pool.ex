defmodule JobQueue.Pool do
  @moduledoc """
  Udržuje požadovaný počet workerů pod `DynamicSupervisor`em.

  Workery mají `restart: :permanent`, takže spadlého workera nahradí
  supervisor sám. Pool je ve stromu za supervisorem (strategie `:rest_for_one`),
  takže když se restartuje supervisor workerů, pool workery znovu spustí.
  """

  use GenServer

  alias JobQueue.Runner

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))
  end

  @doc "Pidy běžících workerů."
  @spec workers(GenServer.server()) :: [pid()]
  def workers(pool), do: GenServer.call(pool, :workers)

  @doc "Změní počet workerů. Ukončení pracujícího workera znamená nový pokus jeho úlohy."
  @spec resize(GenServer.server(), pos_integer()) :: :ok
  def resize(pool, size) when is_integer(size) and size > 0,
    do: GenServer.call(pool, {:resize, size})

  @impl true
  def init(opts) do
    state = %{supervisor: Keyword.fetch!(opts, :supervisor), queue: Keyword.fetch!(opts, :queue)}
    resize_to(state, Keyword.fetch!(opts, :size))
    {:ok, state}
  end

  @impl true
  def handle_call(:workers, _from, state), do: {:reply, pids(state), state}

  def handle_call({:resize, size}, _from, state) do
    resize_to(state, size)
    {:reply, :ok, state}
  end

  defp resize_to(state, size) do
    current = pids(state)

    if size > length(current) do
      for _i <- 1..(size - length(current)) do
        {:ok, _pid} = DynamicSupervisor.start_child(state.supervisor, {Runner, state.queue})
      end
    else
      current
      |> Enum.take(length(current) - size)
      |> Enum.each(&DynamicSupervisor.terminate_child(state.supervisor, &1))
    end
  end

  defp pids(state) do
    for {_id, pid, _type, _modules} <- DynamicSupervisor.which_children(state.supervisor),
        is_pid(pid),
        do: pid
  end
end
