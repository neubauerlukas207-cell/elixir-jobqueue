defmodule JobQueue.QueueTest do
  use JobQueue.QueueCase, async: true

  alias JobQueue.TestWorkers.AlwaysFail
  alias JobQueue.TestWorkers.CrashOnce
  alias JobQueue.TestWorkers.Gate
  alias JobQueue.TestWorkers.Notify
  alias JobQueue.TestWorkers.Raise
  alias JobQueue.TestWorkers.Sleep
  alias JobQueue.Workers.Echo

  describe "základní běh" do
    test "provede úlohu a uloží výsledek", %{queue: q, dir: dir} do
      start_queue(q, dir)
      {:ok, job} = JobQueue.enqueue(Echo, %{"msg" => "ahoj"}, queue: q)

      done = await_state(q, job.id, :completed)
      assert done.result == %{"msg" => "ahoj"}
      assert done.attempt == 1
      assert done.completed_at >= done.attempted_at
    end

    test "statistiky počítají úlohy podle stavu a workery", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 3)
      {:ok, _job} = JobQueue.enqueue(Echo, %{}, queue: q, schedule_in: 60_000)
      {:ok, done} = JobQueue.enqueue(Echo, %{}, queue: q)
      await_state(q, done.id, :completed)

      assert %{scheduled: 1, completed: 1, dead: 0, workers: 3, idle_workers: 3} =
               JobQueue.stats(q)
    end

    test "neznámé id vrátí :not_found", %{queue: q, dir: dir} do
      start_queue(q, dir)
      assert JobQueue.get("nic", q) == {:error, :not_found}
      assert JobQueue.retry("nic", q) == {:error, :not_found}
    end
  end

  describe "priority a plánování" do
    test "úlohy se zpracují podle priority, při shodě v pořadí zařazení", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 1)
      # Jediného workera zablokujeme, aby se všechny úlohy nahromadily ve frontě.
      {:ok, _gate} = JobQueue.enqueue(Gate, %{pid: self()}, queue: q)
      assert_receive {:gate_ready, gate}

      for {tag, priority} <- [a: 5, b: 1, c: 9, d: 1, e: 0, f: 5] do
        {:ok, _job} =
          JobQueue.enqueue(Notify, %{pid: self(), tag: tag}, queue: q, priority: priority)
      end

      send(gate, :open)
      order = for _i <- 1..6, do: receive_tag()
      assert order == [:e, :b, :d, :a, :f, :c]
    end

    test "naplánovaná úloha nepoběží dřív, než je její čas", %{queue: q, dir: dir} do
      start_queue(q, dir)

      {:ok, later} =
        JobQueue.enqueue(Notify, %{pid: self(), tag: :later}, queue: q, schedule_in: 300)

      {:ok, _soon} =
        JobQueue.enqueue(Notify, %{pid: self(), tag: :soon}, queue: q, schedule_in: 100)

      assert later.state == :scheduled

      refute_receive {:ran, _tag, _attempt, _pid}, 80
      assert_receive {:ran, :soon, 1, _pid}, 500
      refute_receive {:ran, :later, _attempt, _pid}, 100
      assert_receive {:ran, :later, 1, _pid}, 500
    end
  end

  describe "chyby, opakování a dead-letter fronta" do
    test "neúspěšná úloha se opakuje s exponenciálním backoffem", %{queue: q, dir: dir} do
      start_queue(q, dir, backoff: [base_ms: 40, max_ms: 10_000, jitter: 0.0])
      attach_telemetry(q)
      {:ok, job} = JobQueue.enqueue(AlwaysFail, %{pid: self()}, queue: q, max_attempts: 4)

      times =
        for attempt <- 1..4 do
          assert_receive {:failed, ^attempt, at}, 2_000
          at
        end

      gaps = times |> Enum.chunk_every(2, 1, :discard) |> Enum.map(fn [a, b] -> b - a end)

      for {gap, expected} <- Enum.zip(gaps, [40, 80, 160]) do
        assert gap >= expected, "mezera #{gap} ms je kratší než backoff #{expected} ms"

        assert gap < expected + 150,
               "mezera #{gap} ms je zbytečně dlouhá (backoff #{expected} ms)"
      end

      dead = await_state(q, job.id, :dead)
      assert dead.attempt == 4
      assert Enum.map(dead.errors, & &1.attempt) == [4, 3, 2, 1]
      assert Enum.all?(dead.errors, &(&1.kind == :error and &1.message =~ "selhání"))
      assert [%{id: id}] = JobQueue.dead_letters(q)
      assert id == job.id

      assert_receive {:telemetry, [:job_queue, :job, :exception], _measurements, %{retry_in: 40}}
      assert_receive {:telemetry, [:job_queue, :job, :exception], _measurements, %{retry_in: nil}}
      assert_receive {:telemetry, [:job_queue, :job, :dead], _measurements, %{job: %{id: ^id}}}
      refute_receive {:failed, _attempt, _at}, 200
    end

    test "výjimka v úloze je neúspěšný pokus, worker přitom nespadne", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 1)
      [worker] = JobQueue.workers(q)
      {:ok, job} = JobQueue.enqueue(Raise, %{}, queue: q, max_attempts: 1)

      dead = await_state(q, job.id, :dead)
      assert [%{kind: :error, message: "bum"}] = dead.errors
      assert JobQueue.workers(q) == [worker]
    end

    test "úlohu z dead-letter fronty jde vrátit do fronty", %{queue: q, dir: dir} do
      start_queue(q, dir)
      {:ok, job} = JobQueue.enqueue(AlwaysFail, %{pid: self()}, queue: q, max_attempts: 1)
      assert_receive {:failed, 1, _at}
      await_state(q, job.id, :dead)

      assert {:ok, %{state: :available, attempt: 0}} = JobQueue.retry(job.id, q)
      assert_receive {:failed, 1, _at}
      dead_again = await_state(q, job.id, :dead)
      assert length(dead_again.errors) == 2

      {:ok, ok_job} = JobQueue.enqueue(Echo, %{}, queue: q)
      await_state(q, ok_job.id, :completed)
      assert JobQueue.retry(ok_job.id, q) == {:error, :not_dead}
    end
  end

  describe "supervize workerů" do
    test "když worker spadne, supervisor ho nahradí a úloha se zopakuje", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 2)
      before = JobQueue.workers(q)
      {:ok, job} = JobQueue.enqueue(CrashOnce, %{pid: self()}, queue: q, max_attempts: 3)

      assert_receive {:attempt, 1, crashed}
      assert_receive {:attempt, 2, retried}

      done = await_state(q, job.id, :completed)
      assert done.attempt == 2
      assert [%{kind: :crash, attempt: 1, message: "worker spadl: :killed"}] = done.errors

      refute Process.alive?(crashed)
      assert crashed in before
      assert retried != crashed

      # pool je zase plný, spadlý worker v něm už není
      assert eventually(fn -> length(JobQueue.workers(q)) == 2 end)
      refute crashed in JobQueue.workers(q)
      assert eventually(fn -> JobQueue.stats(q).workers == 2 end)
    end

    test "úloha přes časový limit je ukončena a zopakována", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 2)
      opts = [queue: q, timeout: 50, max_attempts: 2]
      {:ok, job} = JobQueue.enqueue(Sleep, %{pid: self(), ms: 5_000}, opts)

      assert_receive {:sleeping, 1, first}
      assert_receive {:sleeping, 2, second}, 1_000
      assert first != second

      dead = await_state(q, job.id, :dead)
      assert Enum.map(dead.errors, & &1.kind) == [:timeout, :timeout]
      assert hd(dead.errors).message == "překročen časový limit 50 ms"
      refute Process.alive?(first)
      assert eventually(fn -> length(JobQueue.workers(q)) == 2 end)
    end
  end

  describe "souběh" do
    @tag timeout: 60_000
    test "1000 úloh zařazených souběžně proběhne každá právě jednou", %{queue: q, dir: dir} do
      start_queue(q, dir, concurrency: 8)
      test = self()

      1..1_000
      |> Task.async_stream(
        fn n -> {:ok, _job} = JobQueue.enqueue(Notify, %{pid: test, tag: n}, queue: q) end,
        max_concurrency: 50
      )
      |> Stream.run()

      runs =
        for _i <- 1..1_000 do
          assert_receive {:ran, n, 1, pid}, 5_000
          {n, pid}
        end

      assert runs |> Enum.map(&elem(&1, 0)) |> Enum.sort() == Enum.to_list(1..1_000)
      refute_receive {:ran, _tag, _attempt, _pid}, 200

      # práce se opravdu rozdělila mezi víc workerů
      assert runs |> Enum.map(&elem(&1, 1)) |> Enum.uniq() |> length() > 1

      assert eventually(fn -> JobQueue.stats(q).completed == 1_000 end)
      assert %{available: 0, executing: 0, retryable: 0, dead: 0} = JobQueue.stats(q)
    end
  end

  describe "telemetry" do
    test "posílá eventy enqueue, start a stop", %{queue: q, dir: dir} do
      start_queue(q, dir)
      attach_telemetry(q)
      {:ok, %{id: id}} = JobQueue.enqueue(Echo, %{}, queue: q, priority: 2)

      assert_receive {:telemetry, [:job_queue, :job, :enqueue], %{system_time: _time},
                      %{job: %{id: ^id, priority: 2}}}

      assert_receive {:telemetry, [:job_queue, :job, :start], %{queue_time: queue_time},
                      %{job: %{id: ^id, attempt: 1}}}

      assert_receive {:telemetry, [:job_queue, :job, :stop], %{duration: duration},
                      %{job: %{id: ^id, state: :completed}}}

      assert queue_time >= 0
      assert is_integer(duration) and duration >= 0
    end
  end

  defp receive_tag do
    assert_receive {:ran, tag, _attempt, _pid}
    tag
  end
end
