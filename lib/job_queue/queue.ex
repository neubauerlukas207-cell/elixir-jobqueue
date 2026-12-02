defmodule JobQueue.Queue do
  @moduledoc """
  Dispečer fronty – jediný proces, který mění stav úloh.

  Drží:

    * `jobs` – všechny úlohy podle id (zrcadlo DETS tabulky),
    * `ready` – připravené úlohy seřazené podle `{priorita, pořadí}`,
    * `scheduled` – naplánované a čekající na další pokus podle `{run_at, pořadí}`,
      na nejbližší z nich je nastavený jediný časovač,
    * `idle` / `running` – volné a pracující workery z poolu.

  Každá změna stavu úlohy se nejdřív zapíše do DETS. Workery hlídá přes
  `Process.monitor/1`: když worker spadne (nebo ho dispečer zabije po
  překročení timeoutu), úloha se počítá jako neúspěšný pokus a supervisor
  poolu mezitím spustí nového workera, který se sám přihlásí.
  """

  use GenServer

  alias JobQueue.Backoff
  alias JobQueue.Job
  alias JobQueue.Store
  alias JobQueue.Telemetry

  defstruct [
    :instance,
    :table,
    :timer,
    jobs: %{},
    ready: :gb_sets.new(),
    scheduled: :gb_sets.new(),
    idle: [],
    workers: %{},
    running: %{},
    seq: 0,
    backoff: []
  ]

  # --- API ------------------------------------------------------------------

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :name))
  end

  @spec enqueue(GenServer.server(), Job.t()) :: {:ok, Job.t()}
  def enqueue(server, %Job{} = job), do: GenServer.call(server, {:enqueue, job})

  @spec get(GenServer.server(), String.t()) :: {:ok, Job.t()} | {:error, :not_found}
  def get(server, id), do: GenServer.call(server, {:get, id})

  @spec list(GenServer.server(), Job.state() | :all) :: [Job.t()]
  def list(server, state), do: GenServer.call(server, {:list, state})

  @spec stats(GenServer.server()) :: map()
  def stats(server), do: GenServer.call(server, :stats)

  @spec retry(GenServer.server(), String.t()) :: {:ok, Job.t()} | {:error, :not_found | :not_dead}
  def retry(server, id), do: GenServer.call(server, {:retry, id})

  @doc false
  def checkin(server, worker), do: GenServer.cast(server, {:checkin, worker})

  @doc false
  def done(server, worker, ref, result), do: GenServer.cast(server, {:done, worker, ref, result})

  # --- start a obnova -------------------------------------------------------

  @impl true
  def init(opts) do
    # Při vypnutí aplikace chceme projít terminate/2 a tabulku řádně zavřít.
    Process.flag(:trap_exit, true)
    instance = Keyword.fetch!(opts, :instance)

    case Store.open(instance, Keyword.fetch!(opts, :data_dir)) do
      {:ok, table} ->
        state = %__MODULE__{
          instance: instance,
          table: table,
          backoff: Keyword.get(opts, :backoff, [])
        }

        {:ok, state |> recover() |> schedule_timer()}

      {:error, reason} ->
        {:stop, {:store_open_failed, reason}}
    end
  end

  # Načte úlohy z DETS. Úloha, která běžela v okamžiku pádu nebo vypnutí,
  # se počítá jako přerušený pokus a jde znovu do fronty (s backoffem).
  defp recover(state) do
    state.table
    |> Store.all()
    |> Enum.sort_by(&{&1.inserted_at, &1.id})
    |> Enum.reduce(state, fn
      %Job{state: :executing} = job, acc ->
        acc |> put_job(job) |> fail(job, :interrupted, "přerušeno restartem fronty")

      job, acc ->
        acc |> put_job(job) |> index(job)
    end)
  end

  @impl true
  def terminate(_reason, state) do
    Store.close(state.table)
  end

  # --- volání ---------------------------------------------------------------

  @impl true
  def handle_call({:enqueue, job}, _from, state) do
    emit(state, :enqueue, %{system_time: System.system_time()}, %{job: job})
    state = state |> save(job) |> index(job) |> schedule_timer() |> dispatch()
    {:reply, {:ok, job}, state}
  end

  def handle_call({:get, id}, _from, state) do
    reply =
      case Map.fetch(state.jobs, id) do
        {:ok, job} -> {:ok, job}
        :error -> {:error, :not_found}
      end

    {:reply, reply, state}
  end

  def handle_call({:list, filter}, _from, state) do
    jobs =
      state.jobs
      |> Map.values()
      |> Enum.filter(&(filter == :all or &1.state == filter))
      |> Enum.sort_by(&{&1.inserted_at, &1.id})

    {:reply, jobs, state}
  end

  def handle_call(:stats, _from, state) do
    counts = Map.new(Job.states(), &{&1, 0})

    counts =
      state.jobs
      |> Map.values()
      |> Enum.frequencies_by(& &1.state)
      |> then(&Map.merge(counts, &1))

    workers = %{workers: map_size(state.workers), idle_workers: length(state.idle)}
    {:reply, Map.merge(counts, workers), state}
  end

  def handle_call({:retry, id}, _from, state) do
    case Map.fetch(state.jobs, id) do
      {:ok, %Job{state: :dead} = job} ->
        job = %{job | state: :available, attempt: 0, run_at: now_ms()}
        state = state |> save(job) |> index(job) |> dispatch()
        {:reply, {:ok, job}, state}

      {:ok, _job} ->
        {:reply, {:error, :not_dead}, state}

      :error ->
        {:reply, {:error, :not_found}, state}
    end
  end

  # --- zprávy od workerů ----------------------------------------------------

  @impl true
  def handle_cast({:checkin, worker}, state) do
    workers = Map.put_new_lazy(state.workers, worker, fn -> Process.monitor(worker) end)
    {:noreply, dispatch(%{state | workers: workers, idle: [worker | state.idle]})}
  end

  def handle_cast({:done, worker, ref, result}, state) do
    case Map.fetch(state.running, worker) do
      {:ok, %{ref: ^ref} = run} ->
        Process.cancel_timer(run.timer)
        running = Map.delete(state.running, worker)
        state = %{state | running: running, idle: [worker | state.idle]}
        {:noreply, state |> finish(run, result) |> schedule_timer() |> dispatch()}

      _stale ->
        {:noreply, state}
    end
  end

  # --- časovače a pády ------------------------------------------------------

  @impl true
  def handle_info({:tick, token}, %{timer: {_timer, token}} = state) do
    state = %{state | timer: nil}
    {:noreply, state |> promote_due(now_ms()) |> schedule_timer() |> dispatch()}
  end

  # Zpráva ze zrušeného časovače, který stihl vypršet.
  def handle_info({:tick, _stale}, state), do: {:noreply, state}

  def handle_info({:timeout, worker, ref}, state) do
    case Map.fetch(state.running, worker) do
      {:ok, %{ref: ^ref} = run} ->
        # Worker nejde přerušit jinak než ukončením. Supervisor spustí nový.
        Process.exit(worker, :kill)
        job = Map.fetch!(state.jobs, run.job_id)
        state = %{state | running: Map.delete(state.running, worker)}
        message = "překročen časový limit #{job.timeout} ms"
        {:noreply, state |> fail_run(run, :timeout, message) |> schedule_timer() |> dispatch()}

      _stale ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, _monitor, :process, worker, reason}, state) do
    state = %{
      state
      | workers: Map.delete(state.workers, worker),
        idle: List.delete(state.idle, worker)
    }

    case Map.pop(state.running, worker) do
      {nil, _running} ->
        {:noreply, state}

      {run, running} ->
        Process.cancel_timer(run.timer)
        state = %{state | running: running}
        message = "worker spadl: #{inspect(reason)}"
        {:noreply, state |> fail_run(run, :crash, message) |> schedule_timer() |> dispatch()}
    end
  end

  def handle_info({:EXIT, _pid, _reason}, state), do: {:noreply, state}

  # --- přidělování úloh -----------------------------------------------------

  defp dispatch(%{idle: [worker | idle]} = state) do
    if :gb_sets.is_empty(state.ready) do
      state
    else
      {{_priority, _seq, id}, ready} = :gb_sets.take_smallest(state.ready)
      job = Map.fetch!(state.jobs, id)
      now = now_ms()
      job = %{job | state: :executing, attempt: job.attempt + 1, attempted_at: now}

      ref = make_ref()
      timer = Process.send_after(self(), {:timeout, worker, ref}, job.timeout)
      run = %{ref: ref, job_id: id, timer: timer, started: System.monotonic_time()}

      # Stav :executing musí být na disku dřív, než úloha začne běžet.
      state = save(%{state | idle: idle, ready: ready}, job)
      send(worker, {:perform, ref, job})

      emit(state, :start, %{system_time: System.system_time(), queue_time: now - job.run_at}, %{
        job: job
      })

      dispatch(%{state | running: Map.put(state.running, worker, run)})
    end
  end

  defp dispatch(state), do: state

  defp finish(state, run, {:ok, value}) do
    job = Map.fetch!(state.jobs, run.job_id)
    job = %{job | state: :completed, completed_at: now_ms(), result: value}
    emit(state, :stop, %{duration: duration(run)}, %{job: job, result: value})
    save(state, job)
  end

  defp finish(state, run, {:error, {kind, message}}), do: fail_run(state, run, kind, message)

  defp fail_run(state, run, kind, message) do
    job = Map.fetch!(state.jobs, run.job_id)
    fail(state, job, kind, message, duration(run))
  end

  # Neúspěšný pokus: zapíše chybu a buď naplánuje další pokus s backoffem,
  # nebo úlohu přesune do dead-letter fronty.
  defp fail(state, job, kind, message, duration \\ 0) do
    now = now_ms()
    error = %{attempt: job.attempt, kind: kind, message: message, at: now}
    job = %{job | errors: [error | job.errors]}

    if job.attempt < job.max_attempts do
      delay = Backoff.delay(max(job.attempt, 1), state.backoff)
      job = %{job | state: :retryable, run_at: now + delay}
      emit_exception(state, job, duration, kind, message, delay)
      state |> save(job) |> index(job)
    else
      job = %{job | state: :dead}
      emit_exception(state, job, duration, kind, message, nil)
      emit(state, :dead, %{system_time: System.system_time()}, %{job: job})
      save(state, job)
    end
  end

  defp emit_exception(state, job, duration, kind, message, retry_in) do
    meta = %{job: job, kind: kind, reason: message, retry_in: retry_in}
    emit(state, :exception, %{duration: duration}, meta)
  end

  # --- indexy a plánovač ----------------------------------------------------

  defp index(state, %Job{state: :available} = job) do
    entry = {job.priority, state.seq, job.id}
    %{state | ready: :gb_sets.add(entry, state.ready), seq: state.seq + 1}
  end

  defp index(state, %Job{state: waiting} = job) when waiting in [:scheduled, :retryable] do
    entry = {job.run_at, state.seq, job.id}
    %{state | scheduled: :gb_sets.add(entry, state.scheduled), seq: state.seq + 1}
  end

  defp index(state, _job), do: state

  defp promote_due(state, now) do
    if :gb_sets.is_empty(state.scheduled) do
      state
    else
      promote_first(state, :gb_sets.smallest(state.scheduled), now)
    end
  end

  defp promote_first(state, {run_at, _seq, id} = entry, now) when run_at <= now do
    job = %{Map.fetch!(state.jobs, id) | state: :available}
    state = %{state | scheduled: :gb_sets.delete(entry, state.scheduled)}
    state |> save(job) |> index(job) |> promote_due(now)
  end

  defp promote_first(state, _entry, _now), do: state

  # Jeden časovač na nejbližší naplánovanou úlohu. Token ve zprávě odliší
  # aktuální časovač od zrušeného, jehož zpráva už mohla dorazit.
  defp schedule_timer(state) do
    with {timer, _token} <- state.timer, do: Process.cancel_timer(timer)

    if :gb_sets.is_empty(state.scheduled) do
      %{state | timer: nil}
    else
      {run_at, _seq, _id} = :gb_sets.smallest(state.scheduled)
      token = make_ref()
      timer = Process.send_after(self(), {:tick, token}, max(run_at - now_ms(), 0))
      %{state | timer: {timer, token}}
    end
  end

  # --- pomocné --------------------------------------------------------------

  defp save(state, job) do
    Store.put(state.table, job)
    put_job(state, job)
  end

  defp put_job(state, job), do: %{state | jobs: Map.put(state.jobs, job.id, job)}

  defp emit(state, event, measurements, meta) do
    Telemetry.emit(event, measurements, Map.put(meta, :queue, state.instance))
  end

  defp duration(run), do: System.monotonic_time() - run.started

  defp now_ms, do: System.system_time(:millisecond)
end
