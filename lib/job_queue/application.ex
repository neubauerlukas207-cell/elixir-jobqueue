defmodule JobQueue.Application do
  @moduledoc false

  use Application

  alias JobQueue.Telemetry

  require Logger

  @impl true
  def start(_type, _args) do
    env = Application.get_all_env(:job_queue)
    if env[:log_events], do: Telemetry.attach_logger()

    queue_opts = [
      name: JobQueue,
      data_dir: env[:data_dir],
      concurrency: env[:concurrency],
      backoff: env[:backoff]
    ]

    children =
      [
        {Registry, keys: :unique, name: JobQueue.Registry},
        {JobQueue, queue_opts}
      ] ++ http(env)

    Supervisor.start_link(children, strategy: :one_for_one, name: JobQueue.AppSupervisor)
  end

  defp http(env) do
    if env[:start_http] do
      Logger.info("HTTP API poslouchá na portu #{env[:http_port]}")
      [{Bandit, plug: {JobQueue.API, queue: JobQueue}, port: env[:http_port]}]
    else
      []
    end
  end
end
