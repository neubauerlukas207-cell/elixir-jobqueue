defmodule JobQueue.Telemetry do
  @moduledoc """
  Telemetry eventy fronty.

  | Event | Měření | Metadata |
  |---|---|---|
  | `[:job_queue, :job, :enqueue]` | `system_time` | `queue`, `job` |
  | `[:job_queue, :job, :start]` | `system_time`, `queue_time` (ms) | `queue`, `job` |
  | `[:job_queue, :job, :stop]` | `duration` (native) | `queue`, `job`, `result` |
  | `[:job_queue, :job, :exception]` | `duration` (native) | `queue`, `job`, `kind`, `reason`, `retry_in` |
  | `[:job_queue, :job, :dead]` | `system_time` | `queue`, `job` |

  `kind` je `:error`, `:throw`, `:exit`, `:timeout`, `:crash` nebo `:interrupted`,
  `retry_in` je zpoždění dalšího pokusu v ms, nebo `nil`, když další pokus nebude.
  """

  require Logger

  @prefix [:job_queue, :job]
  @events Enum.map([:enqueue, :start, :stop, :exception, :dead], &(@prefix ++ [&1]))

  @doc "Seznam všech eventů (např. pro `:telemetry.attach_many/4`)."
  @spec events() :: [[atom()]]
  def events, do: @events

  @doc false
  def emit(event, measurements, metadata) do
    :telemetry.execute(@prefix ++ [event], measurements, metadata)
  end

  @doc "Připojí jednoduchý handler, který eventy loguje přes `Logger`."
  @spec attach_logger(term()) :: :ok | {:error, :already_exists}
  def attach_logger(handler_id \\ "job-queue-logger") do
    :telemetry.attach_many(handler_id, @events, &__MODULE__.log_event/4, nil)
  end

  @doc false
  def log_event([:job_queue, :job, event], measurements, %{job: job} = meta, _config) do
    label = "[#{inspect(meta.queue)}] #{inspect(job.worker)} #{job.id}"

    case event do
      :enqueue ->
        Logger.info("#{label} zařazena (priorita #{job.priority})")

      :start ->
        Logger.info("#{label} start, pokus #{job.attempt}/#{job.max_attempts}")

      :stop ->
        Logger.info("#{label} hotovo za #{ms(measurements.duration)} ms")

      :exception ->
        Logger.warning("#{label} selhala (#{meta.kind}): #{meta.reason}#{retry(meta)}")

      :dead ->
        Logger.error("#{label} přesunuta do dead-letter fronty")
    end
  end

  defp ms(native), do: System.convert_time_unit(native, :native, :microsecond) / 1000

  defp retry(%{retry_in: nil}), do: ""
  defp retry(%{retry_in: delay}), do: ", další pokus za #{delay} ms"
end
