defmodule JobQueue.APITest do
  use JobQueue.QueueCase, async: true

  import Plug.Conn
  import Plug.Test

  alias JobQueue.API
  alias JobQueue.Workers.Echo
  alias JobQueue.Workers.Flaky

  setup %{queue: q, dir: dir} do
    start_queue(q, dir)
    {:ok, opts: API.init(queue: q, workers: %{"echo" => Echo, "flaky" => Flaky})}
  end

  defp request(method, path, body \\ nil, opts) do
    conn =
      case body do
        nil -> conn(method, path)
        body when is_binary(body) -> conn(method, path, body)
        body -> conn(method, path, Jason.encode!(body))
      end

    conn = conn |> put_req_header("content-type", "application/json") |> API.call(opts)
    {conn.status, Jason.decode!(conn.resp_body)}
  end

  test "GET /health", %{opts: opts} do
    assert request(:get, "/health", opts) == {200, %{"status" => "ok"}}
  end

  test "POST /jobs zařadí úlohu a GET /jobs/:id vrátí její stav", %{queue: q, opts: opts} do
    {status, body} =
      request(:post, "/jobs", %{worker: "echo", args: %{msg: "ahoj"}, priority: 1}, opts)

    assert status == 201
    assert %{"id" => id, "priority" => 1, "worker" => "JobQueue.Workers.Echo"} = body
    await_state(q, id, :completed)

    assert {200, %{"state" => "completed", "attempt" => 1, "result" => result}} =
             request(:get, "/jobs/#{id}", opts)

    assert result =~ "ahoj"
  end

  test "naplánovaná úloha přes API", %{opts: opts} do
    {201, body} = request(:post, "/jobs", %{worker: "echo", schedule_in: 60_000}, opts)
    assert body["state"] == "scheduled"
    assert {200, %{"scheduled" => 1}} = request(:get, "/stats", opts)
  end

  test "validace vstupu", %{opts: opts} do
    assert {400, %{"error" => "neplatný JSON"}} = request(:post, "/jobs", "{nope", opts)

    assert {400, %{"error" => "tělo musí být JSON objekt"}} =
             request(:post, "/jobs", [1, 2], opts)

    assert {422, %{"error" => "neznámý worker \"rm\", povolené: echo, flaky"}} =
             request(:post, "/jobs", %{worker: "rm"}, opts)

    assert {422, %{"error" => "neznámá pole: color"}} =
             request(:post, "/jobs", %{worker: "echo", color: "red"}, opts)

    assert {422, %{"error" => "priority musí být celé číslo 0–9, je 42"}} =
             request(:post, "/jobs", %{worker: "echo", priority: 42}, opts)
  end

  test "dead-letter fronta: výpis a vrácení úlohy", %{queue: q, opts: opts} do
    {201, %{"id" => id}} =
      request(:post, "/jobs", %{worker: "flaky", args: %{succeed_on: 99}, max_attempts: 2}, opts)

    await_state(q, id, :dead)

    assert {200, %{"jobs" => [%{"id" => ^id, "errors" => errors}]}} =
             request(:get, "/jobs?state=dead", opts)

    assert length(errors) == 2

    assert {200, %{"state" => "available", "attempt" => 0}} =
             request(:post, "/jobs/#{id}/retry", opts)

    assert {400, %{"error" => "neznámý stav" <> _rest}} =
             request(:get, "/jobs?state=zombie", opts)
  end

  test "chybové stavy", %{opts: opts} do
    assert {404, _body} = request(:get, "/jobs/neexistuje", opts)
    assert {404, _body} = request(:post, "/jobs/neexistuje/retry", opts)
    assert {404, %{"error" => "nenalezeno"}} = request(:get, "/nic", opts)

    {201, %{"id" => id}} = request(:post, "/jobs", %{worker: "echo", schedule_in: 60_000}, opts)
    assert {409, _body} = request(:post, "/jobs/#{id}/retry", opts)
  end
end
