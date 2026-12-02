defmodule JobQueue.ApplicationTest do
  # Restartuje celou aplikaci, proto nesmí běžet souběžně s ostatními testy.
  use ExUnit.Case, async: false

  alias JobQueue.Workers.Echo

  test "výchozí fronta přežije restart aplikace" do
    {:ok, job} = JobQueue.enqueue(Echo, %{"app" => true}, schedule_in: 600_000)

    :ok = Application.stop(:job_queue)
    {:ok, _apps} = Application.ensure_all_started(:job_queue)

    assert JobQueue.get(job.id) == {:ok, job}
    assert JobQueue.stats().scheduled >= 1
  end
end
