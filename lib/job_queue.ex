defmodule JobQueue do
  @moduledoc """
  Perzistentní fronta úloh nad OTP.

  Instance fronty je supervizní strom (strategie `:rest_for_one`):

      JobQueue (Supervisor)
      ├── JobQueue.Queue              dispečer + DETS tabulka
      ├── DynamicSupervisor           pool workerů (JobQueue.Runner)
      └── JobQueue.Pool               udržuje počet workerů

  Aplikace startuje výchozí instanci `JobQueue`; další instance (např. v testech)
  jde spustit přes `start_link/1` s vlastním `:name` a `:data_dir`.

  ## Příklad

      {:ok, job} = JobQueue.enqueue(MyApp.SendEmail, %{"to" => "a@example.com"}, priority: 0)
      {:ok, _job} = JobQueue.enqueue(MyApp.Report, %{}, schedule_in: :timer.minutes(5))
      JobQueue.get(job.id)
      JobQueue.stats()
  """

  use Supervisor

  alias JobQueue.Job
  alias JobQueue.Pool
  alias JobQueue.Queue

  @default __MODULE__

  @doc """
  Spustí instanci fronty.

  Volby: `:name` (atom, výchozí `JobQueue`), `:data_dir` (adresář pro DETS),
  `:concurrency` (počet workerů, výchozí 10), `:backoff` (viz `JobQueue.Backoff`).
  """
  def start_link(opts) do
    name = Keyword.get(opts, :name, @default)
    Supervisor.start_link(__MODULE__, Keyword.put(opts, :name, name), name: name)
  end

  def child_spec(opts) do
    %{
      id: Keyword.get(opts, :name, @default),
      start: {__MODULE__, :start_link, [opts]},
      type: :supervisor
    }
  end

  @impl true
  def init(opts) do
    name = Keyword.fetch!(opts, :name)

    queue_opts = [
      name: via(name, :queue),
      instance: name,
      data_dir: Keyword.get(opts, :data_dir, "data"),
      backoff: Keyword.get(opts, :backoff, [])
    ]

    pool_opts = [
      name: via(name, :pool),
      supervisor: via(name, :workers),
      queue: via(name, :queue),
      size: Keyword.get(opts, :concurrency, 10)
    ]

    children = [
      {Queue, queue_opts},
      {DynamicSupervisor, name: via(name, :workers), strategy: :one_for_one, max_restarts: 1_000},
      {Pool, pool_opts}
    ]

    Supervisor.init(children, strategy: :rest_for_one)
  end

  @doc """
  Zařadí úlohu. Volby viz `JobQueue.Job.new/3`, navíc `:queue` (instance).
  """
  @spec enqueue(module(), term(), keyword()) :: {:ok, Job.t()} | {:error, String.t()}
  def enqueue(worker, args \\ %{}, opts \\ []) do
    {queue, opts} = Keyword.pop(opts, :queue, @default)

    case Job.new(worker, args, opts) do
      {:ok, job} -> Queue.enqueue(via(queue, :queue), job)
      {:error, reason} -> {:error, reason}
    end
  end

  @doc "Vrátí úlohu podle id."
  @spec get(String.t(), atom()) :: {:ok, Job.t()} | {:error, :not_found}
  def get(id, queue \\ @default), do: Queue.get(via(queue, :queue), id)

  @doc "Úlohy v daném stavu (nebo `:all`), od nejstarší."
  @spec list(Job.state() | :all, atom()) :: [Job.t()]
  def list(state \\ :all, queue \\ @default), do: Queue.list(via(queue, :queue), state)

  @doc "Dead-letter fronta: úlohy, kterým došly pokusy."
  @spec dead_letters(atom()) :: [Job.t()]
  def dead_letters(queue \\ @default), do: list(:dead, queue)

  @doc "Vrátí úlohu z dead-letter fronty zpět do fronty s novými pokusy."
  @spec retry(String.t(), atom()) :: {:ok, Job.t()} | {:error, :not_found | :not_dead}
  def retry(id, queue \\ @default), do: Queue.retry(via(queue, :queue), id)

  @doc "Počty úloh podle stavu a počet workerů."
  @spec stats(atom()) :: map()
  def stats(queue \\ @default), do: Queue.stats(via(queue, :queue))

  @doc "Pidy workerů v poolu."
  @spec workers(atom()) :: [pid()]
  def workers(queue \\ @default), do: Pool.workers(via(queue, :pool))

  @doc "Změní počet workerů."
  @spec resize(pos_integer(), atom()) :: :ok
  def resize(size, queue \\ @default), do: Pool.resize(via(queue, :pool), size)

  @doc false
  def via(queue, role), do: {:via, Registry, {JobQueue.Registry, {queue, role}}}
end
