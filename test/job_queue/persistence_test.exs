defmodule JobQueue.PersistenceTest do
  use JobQueue.QueueCase, async: true

  alias JobQueue.TestWorkers.AlwaysFail
  alias JobQueue.TestWorkers.BlockFirst
  alias JobQueue.Workers.Echo

  test "po restartu instance se obnoví naplánované, hotové i mrtvé úlohy", %{queue: q, dir: dir} do
    start_queue(q, dir)

    {:ok, scheduled} =
      JobQueue.enqueue(Echo, %{"k" => "v"}, queue: q, schedule_in: 60_000, priority: 3)

    {:ok, done} = JobQueue.enqueue(Echo, %{"n" => 1}, queue: q)
    {:ok, dead} = JobQueue.enqueue(AlwaysFail, %{pid: self()}, queue: q, max_attempts: 1)
    done = await_state(q, done.id, :completed)
    dead = await_state(q, dead.id, :dead)

    stop_supervised!(q)
    start_queue(q, dir)

    assert JobQueue.get(scheduled.id, q) == {:ok, scheduled}
    assert JobQueue.get(done.id, q) == {:ok, done}
    assert JobQueue.get(dead.id, q) == {:ok, dead}
    assert %{scheduled: 1, completed: 1, dead: 1} = JobQueue.stats(q)
  end

  test "čekající úlohy po restartu proběhnou", %{queue: q, dir: dir} do
    start_queue(q, dir)
    {:ok, job} = JobQueue.enqueue(Echo, %{"x" => 1}, queue: q, schedule_in: 300)
    stop_supervised!(q)

    start_queue(q, dir)
    done = await_state(q, job.id, :completed)
    assert done.result == %{"x" => 1}
  end

  test "úloha přerušená pádem dispečera se po jeho restartu spustí znovu", %{queue: q, dir: dir} do
    start_queue(q, dir)
    {:ok, job} = JobQueue.enqueue(BlockFirst, %{pid: self()}, queue: q)
    assert_receive {:blocking, worker}

    # Tvrdý pád dispečera: supervisor (rest_for_one) restartuje dispečera
    # i pool, nový dispečer načte stav z DETS.
    [{queue_pid, _value}] = Registry.lookup(JobQueue.Registry, {q, :queue})
    Process.exit(queue_pid, :kill)

    assert_receive {:ran, :block_first, 2, _pid}, 3_000
    refute Process.alive?(worker)

    done = await_state(q, job.id, :completed)
    assert done.attempt == 2
    assert [%{kind: :interrupted, attempt: 1}] = done.errors
  end

  test "úloha běžící při vypnutí se po startu zopakuje", %{queue: q, dir: dir} do
    start_queue(q, dir)
    {:ok, job} = JobQueue.enqueue(BlockFirst, %{pid: self()}, queue: q)
    assert_receive {:blocking, _worker}
    assert {:ok, %{state: :executing}} = JobQueue.get(job.id, q)

    stop_supervised!(q)
    start_queue(q, dir)

    assert_receive {:ran, :block_first, 2, _pid}, 3_000
    assert %{state: :completed, attempt: 2} = await_state(q, job.id, :completed)
  end
end
