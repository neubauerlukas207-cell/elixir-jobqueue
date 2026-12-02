import Config

if port = System.get_env("PORT") do
  config :job_queue, http_port: String.to_integer(port)
end

if data_dir = System.get_env("JOB_QUEUE_DATA_DIR") do
  config :job_queue, data_dir: data_dir
end

if concurrency = System.get_env("JOB_QUEUE_CONCURRENCY") do
  config :job_queue, concurrency: String.to_integer(concurrency)
end
