import Config

config :job_queue,
  data_dir: "data",
  concurrency: 10,
  start_http: true,
  http_port: 4000,
  backoff: [base_ms: 1_000, max_ms: 300_000, jitter: 0.1],
  log_events: true,
  api_workers: %{
    "echo" => JobQueue.Workers.Echo,
    "sleep" => JobQueue.Workers.Sleep,
    "flaky" => JobQueue.Workers.Flaky
  }

import_config "#{config_env()}.exs"
