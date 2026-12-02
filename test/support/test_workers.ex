defmodule JobQueue.TestWorkers do
  @moduledoc false

  defmodule Notify do
    @moduledoc false
    @behaviour JobQueue.Worker

    # Pošle testu zprávu o každém spuštění.
    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid} = args, attempt: attempt}) do
      send(pid, {:ran, Map.get(args, :tag), attempt, self()})
      :ok
    end
  end

  defmodule Gate do
    @moduledoc false
    @behaviour JobQueue.Worker

    # Zablokuje workera, dokud test nepošle :open.
    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid}}) do
      send(pid, {:gate_ready, self()})

      receive do
        :open -> :ok
      after
        5_000 -> {:error, "brána se neotevřela"}
      end
    end
  end

  defmodule AlwaysFail do
    @moduledoc false
    @behaviour JobQueue.Worker

    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid}, attempt: attempt}) do
      send(pid, {:failed, attempt, System.monotonic_time(:millisecond)})
      {:error, "selhání č. #{attempt}"}
    end
  end

  defmodule Raise do
    @moduledoc false
    @behaviour JobQueue.Worker

    @impl true
    def perform(_job), do: raise("bum")
  end

  defmodule CrashOnce do
    @moduledoc false
    @behaviour JobQueue.Worker

    # První pokus zabije proces workera, další projdou.
    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid}, attempt: attempt}) do
      send(pid, {:attempt, attempt, self()})
      if attempt == 1, do: Process.exit(self(), :kill)
      :ok
    end
  end

  defmodule Sleep do
    @moduledoc false
    @behaviour JobQueue.Worker

    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid, ms: ms}, attempt: attempt}) do
      send(pid, {:sleeping, attempt, self()})
      Process.sleep(ms)
      :ok
    end
  end

  defmodule BlockFirst do
    @moduledoc false
    @behaviour JobQueue.Worker

    # První pokus visí navždy (simuluje práci přerušenou pádem),
    # další pokusy projdou.
    @impl true
    def perform(%JobQueue.Job{args: %{pid: pid}, attempt: 1}) do
      send(pid, {:blocking, self()})
      Process.sleep(:infinity)
    end

    def perform(%JobQueue.Job{args: %{pid: pid}, attempt: attempt}) do
      send(pid, {:ran, :block_first, attempt, self()})
      :ok
    end
  end
end
