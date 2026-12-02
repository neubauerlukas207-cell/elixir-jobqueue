import Config

config :job_queue,
  data_dir: Path.join(System.tmp_dir!(), "job_queue_test_#{System.os_time()}"),
  concurrency: 2,
  start_http: false,
  backoff: [base_ms: 10, max_ms: 1_000, jitter: 0.0],
  log_events: false

config :logger, level: :warning
