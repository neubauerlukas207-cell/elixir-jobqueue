defmodule JobQueue.Job do
  @moduledoc """
  Úloha ve frontě.

  Životní cyklus:

      :scheduled ──(čas nastal)──► :available ──(volný worker)──► :executing
                                       ▲                              │
                                       │                    úspěch ───┼──► :completed
                                       │                              │
                                       └──(backoff vypršel)── :retryable ◄── chyba, zbývají pokusy
                                                                      │
                                                     chyba, poslední pokus ──► :dead

  Priorita je 0–9, **nižší číslo = vyšší priorita** (0 se zpracuje první).
  Časy (`run_at`, `inserted_at`, …) jsou unixové milisekundy, aby přežily restart.
  """

  @states [:scheduled, :available, :executing, :retryable, :completed, :dead]

  @default_priority 5
  @default_max_attempts 5
  @default_timeout 30_000

  @type state :: :scheduled | :available | :executing | :retryable | :completed | :dead
  @type error_entry :: %{
          attempt: pos_integer(),
          kind: atom(),
          message: String.t(),
          at: integer()
        }
  @type t :: %__MODULE__{
          id: String.t(),
          worker: module(),
          args: term(),
          priority: 0..9,
          state: state(),
          attempt: non_neg_integer(),
          max_attempts: pos_integer(),
          timeout: pos_integer(),
          run_at: integer(),
          inserted_at: integer(),
          attempted_at: integer() | nil,
          completed_at: integer() | nil,
          result: term(),
          errors: [error_entry()]
        }

  @enforce_keys [:id, :worker, :run_at, :inserted_at]
  defstruct [
    :id,
    :worker,
    :run_at,
    :inserted_at,
    :attempted_at,
    :completed_at,
    :result,
    args: %{},
    priority: @default_priority,
    state: :available,
    attempt: 0,
    max_attempts: @default_max_attempts,
    timeout: @default_timeout,
    errors: []
  ]

  @doc "Všechny možné stavy úlohy."
  @spec states() :: [state()]
  def states, do: @states

  @doc """
  Vytvoří novou úlohu a zkontroluje volby.

  Volby: `:priority` (0–9), `:max_attempts` (1–100), `:timeout` (ms),
  `:schedule_in` (ms od teď) nebo `:run_at` (`DateTime` nebo unixové ms).
  """
  @spec new(module(), term(), keyword()) :: {:ok, t()} | {:error, String.t()}
  def new(worker, args, opts \\ []) do
    now = System.system_time(:millisecond)

    with :ok <- validate_worker(worker),
         {:ok, priority} <- int_opt(opts, :priority, @default_priority, 0..9),
         {:ok, max_attempts} <- int_opt(opts, :max_attempts, @default_max_attempts, 1..100),
         {:ok, timeout} <- int_opt(opts, :timeout, @default_timeout, 1..3_600_000),
         {:ok, run_at} <- run_at(opts, now) do
      {:ok,
       %__MODULE__{
         id: generate_id(),
         worker: worker,
         args: args,
         priority: priority,
         max_attempts: max_attempts,
         timeout: timeout,
         run_at: run_at,
         inserted_at: now,
         state: if(run_at > now, do: :scheduled, else: :available)
       }}
    end
  end

  @doc "Převede úlohu na mapu vhodnou pro JSON."
  @spec to_map(t()) :: map()
  def to_map(%__MODULE__{} = job) do
    %{
      id: job.id,
      worker: inspect(job.worker),
      args: job.args,
      priority: job.priority,
      state: job.state,
      attempt: job.attempt,
      max_attempts: job.max_attempts,
      timeout: job.timeout,
      run_at: iso8601(job.run_at),
      inserted_at: iso8601(job.inserted_at),
      attempted_at: iso8601(job.attempted_at),
      completed_at: iso8601(job.completed_at),
      result: if(job.state == :completed, do: inspect(job.result)),
      errors: Enum.map(job.errors, &%{&1 | at: iso8601(&1.at)})
    }
  end

  defp validate_worker(worker) when is_atom(worker) do
    if Code.ensure_loaded?(worker) and function_exported?(worker, :perform, 1) do
      :ok
    else
      {:error, "#{inspect(worker)} neimplementuje JobQueue.Worker (chybí perform/1)"}
    end
  end

  defp validate_worker(worker), do: {:error, "worker musí být modul, je #{inspect(worker)}"}

  defp int_opt(opts, key, default, first..last//1 = range) do
    value = Keyword.get(opts, key, default)

    if is_integer(value) and value in range do
      {:ok, value}
    else
      {:error, "#{key} musí být celé číslo #{first}–#{last}, je #{inspect(value)}"}
    end
  end

  defp run_at(opts, now) do
    case {Keyword.get(opts, :run_at), Keyword.get(opts, :schedule_in)} do
      {nil, nil} -> {:ok, now}
      {nil, ms} when is_integer(ms) and ms >= 0 -> {:ok, now + ms}
      {%DateTime{} = at, nil} -> {:ok, DateTime.to_unix(at, :millisecond)}
      {at, nil} when is_integer(at) and at >= 0 -> {:ok, at}
      _other -> {:error, "zadej buď run_at, nebo nezáporné schedule_in (ms)"}
    end
  end

  defp generate_id do
    8 |> :crypto.strong_rand_bytes() |> Base.encode16(case: :lower)
  end

  defp iso8601(nil), do: nil

  defp iso8601(ms) do
    ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()
  end
end
