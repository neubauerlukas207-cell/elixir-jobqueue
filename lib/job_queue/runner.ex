defmodule JobQueue.Runner do
  @moduledoc """
  Worker z poolu: dlouho žijící proces pod `DynamicSupervisor`em.

  Po startu se přihlásí dispečerovi, dostává od něj úlohy (`{:perform, ref, job}`),
  vykoná je a výsledek pošle zpět. Výjimky, `throw` a `exit` z úlohy zachytí
  a ohlásí jako neúspěšný pokus. Když proces přesto skončí (úloha ho zabije,
  spadne propojený proces, dispečer ho ukončí po timeoutu), supervisor spustí
  nový a dispečer úlohu zopakuje.
  """

  use GenServer

  alias JobQueue.Queue

  def start_link(queue), do: GenServer.start_link(__MODULE__, queue)

  @impl true
  def init(queue), do: {:ok, queue, {:continue, :checkin}}

  @impl true
  def handle_continue(:checkin, queue) do
    Queue.checkin(queue, self())
    {:noreply, queue}
  end

  @impl true
  def handle_info({:perform, ref, job}, queue) do
    Queue.done(queue, self(), ref, execute(job))
    {:noreply, queue}
  end

  @doc false
  @spec execute(JobQueue.Job.t()) :: {:ok, term()} | {:error, {atom(), String.t()}}
  def execute(job) do
    job.worker.perform(job) |> normalize()
  rescue
    exception -> {:error, {:error, Exception.message(exception)}}
  catch
    kind, reason -> {:error, {kind, inspect(reason)}}
  end

  defp normalize(:ok), do: {:ok, nil}
  defp normalize({:ok, value}), do: {:ok, value}
  defp normalize({:error, reason}) when is_binary(reason), do: {:error, {:error, reason}}
  defp normalize({:error, reason}), do: {:error, {:error, inspect(reason)}}
  defp normalize(other), do: {:error, {:error, "neplatná návratová hodnota #{inspect(other)}"}}
end
