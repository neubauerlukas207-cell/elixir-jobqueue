defmodule JobQueue.API do
  @moduledoc """
  Malé HTTP API nad frontou (Plug, v produkci běží na Bandit).

  | Metoda | Cesta | Popis |
  |---|---|---|
  | `GET` | `/health` | kontrola, že server běží |
  | `POST` | `/jobs` | zařadí úlohu, vrací `201` a úlohu |
  | `GET` | `/jobs?state=dead` | výpis úloh (volitelně podle stavu) |
  | `GET` | `/jobs/:id` | stav úlohy |
  | `POST` | `/jobs/:id/retry` | vrátí úlohu z dead-letter fronty |
  | `GET` | `/stats` | počty úloh podle stavu, počet workerů |

  Tělo `POST /jobs`:

      {"worker": "echo", "args": {"msg": "ahoj"}, "priority": 1,
       "schedule_in": 5000, "max_attempts": 3, "timeout": 10000}

  `worker` je jméno z konfigurace `:api_workers` – přes API nejde spustit
  libovolný modul.
  """

  use Plug.Router, copy_opts_to_assign: :api_opts

  alias JobQueue.Job

  @fields ~w(worker args priority schedule_in max_attempts timeout)
  @max_body 1_000_000

  plug :match
  plug :dispatch

  get "/health" do
    send_json(conn, 200, %{status: "ok"})
  end

  get "/stats" do
    send_json(conn, 200, JobQueue.stats(queue(conn)))
  end

  get "/jobs" do
    conn = fetch_query_params(conn)

    case parse_state(conn.query_params["state"]) do
      {:ok, state} ->
        jobs = state |> JobQueue.list(queue(conn)) |> Enum.map(&Job.to_map/1)
        send_json(conn, 200, %{jobs: jobs})

      :error ->
        send_json(conn, 400, %{error: "neznámý stav, povolené: #{Enum.join(Job.states(), ", ")}"})
    end
  end

  post "/jobs" do
    with {:ok, body, conn} <- read_body(conn, length: @max_body),
         {:ok, params} <- decode(body),
         {:ok, worker, args, opts} <- job_params(params, workers(conn)),
         {:ok, job} <- JobQueue.enqueue(worker, args, [queue: queue(conn)] ++ opts) do
      send_json(conn, 201, Job.to_map(job))
    else
      {:bad_request, message} -> send_json(conn, 400, %{error: message})
      {:error, message} when is_binary(message) -> send_json(conn, 422, %{error: message})
      {:more, _partial, conn} -> send_json(conn, 413, %{error: "tělo požadavku je moc velké"})
      {:error, reason} -> send_json(conn, 400, %{error: "tělo nejde přečíst: #{inspect(reason)}"})
    end
  end

  get "/jobs/:id" do
    case JobQueue.get(id, queue(conn)) do
      {:ok, job} -> send_json(conn, 200, Job.to_map(job))
      {:error, :not_found} -> send_json(conn, 404, %{error: "úloha #{id} neexistuje"})
    end
  end

  post "/jobs/:id/retry" do
    case JobQueue.retry(id, queue(conn)) do
      {:ok, job} ->
        send_json(conn, 200, Job.to_map(job))

      {:error, :not_found} ->
        send_json(conn, 404, %{error: "úloha #{id} neexistuje"})

      {:error, :not_dead} ->
        send_json(conn, 409, %{error: "úloha #{id} není v dead-letter frontě"})
    end
  end

  match _ do
    send_json(conn, 404, %{error: "nenalezeno"})
  end

  defp queue(conn), do: Keyword.get(conn.assigns.api_opts, :queue, JobQueue)

  defp workers(conn) do
    Keyword.get_lazy(conn.assigns.api_opts, :workers, fn ->
      Application.get_env(:job_queue, :api_workers, %{})
    end)
  end

  defp decode(body) do
    case Jason.decode(body) do
      {:ok, %{} = params} -> {:ok, params}
      {:ok, _other} -> {:bad_request, "tělo musí být JSON objekt"}
      {:error, _reason} -> {:bad_request, "neplatný JSON"}
    end
  end

  defp job_params(params, workers) do
    unknown = Map.keys(params) -- @fields

    cond do
      unknown != [] ->
        {:error, "neznámá pole: #{Enum.join(unknown, ", ")}"}

      not Map.has_key?(workers, params["worker"]) ->
        allowed = workers |> Map.keys() |> Enum.sort() |> Enum.join(", ")
        {:error, "neznámý worker #{inspect(params["worker"])}, povolené: #{allowed}"}

      true ->
        opts =
          for key <- [:priority, :schedule_in, :max_attempts, :timeout],
              Map.has_key?(params, Atom.to_string(key)),
              do: {key, params[Atom.to_string(key)]}

        {:ok, Map.fetch!(workers, params["worker"]), Map.get(params, "args", %{}), opts}
    end
  end

  defp parse_state(nil), do: {:ok, :all}

  defp parse_state(name) do
    case Enum.find(Job.states(), &(Atom.to_string(&1) == name)) do
      nil -> :error
      state -> {:ok, state}
    end
  end

  defp send_json(conn, status, body) do
    conn
    |> put_resp_content_type("application/json")
    |> send_resp(status, Jason.encode!(body))
  end
end
