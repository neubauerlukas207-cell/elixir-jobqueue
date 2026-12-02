defmodule JobQueue.JobTest do
  use ExUnit.Case, async: true

  alias JobQueue.Job
  alias JobQueue.Workers.Echo

  test "nová úloha má rozumné výchozí hodnoty" do
    assert {:ok, job} = Job.new(Echo, %{"a" => 1})

    assert %Job{state: :available, priority: 5, attempt: 0, max_attempts: 5, errors: []} = job
    assert job.run_at == job.inserted_at
    assert job.id =~ ~r/\A[0-9a-f]{16}\z/
  end

  test "schedule_in a run_at naplánují úlohu do budoucnosti" do
    assert {:ok, %Job{state: :scheduled} = job} = Job.new(Echo, %{}, schedule_in: 60_000)
    assert job.run_at - job.inserted_at == 60_000

    at = DateTime.add(DateTime.utc_now(), 3_600, :second)
    assert {:ok, %Job{state: :scheduled, run_at: run_at}} = Job.new(Echo, %{}, run_at: at)
    assert run_at == DateTime.to_unix(at, :millisecond)
  end

  test "odmítne neplatné volby" do
    assert {:error, "priority musí být celé číslo 0–9, je 10"} = Job.new(Echo, %{}, priority: 10)
    assert {:error, "max_attempts" <> _rest} = Job.new(Echo, %{}, max_attempts: 0)
    assert {:error, "timeout" <> _rest} = Job.new(Echo, %{}, timeout: "1s")
    assert {:error, _message} = Job.new(Echo, %{}, schedule_in: -5)
    assert {:error, _message} = Job.new(Echo, %{}, schedule_in: 5, run_at: 10)
  end

  test "odmítne modul, který neimplementuje perform/1" do
    assert {:error, message} = Job.new(String, %{})
    assert message =~ "neimplementuje JobQueue.Worker"
    assert {:error, _message} = Job.new("echo", %{})
  end

  test "to_map převede časy na ISO 8601 a skryje výsledek nedokončené úlohy" do
    {:ok, job} = Job.new(Echo, %{"x" => 1})
    map = Job.to_map(%{job | result: :secret})

    assert map.worker == "JobQueue.Workers.Echo"
    assert {:ok, _datetime, 0} = DateTime.from_iso8601(map.run_at)
    assert map.completed_at == nil
    assert map.result == nil
  end
end
