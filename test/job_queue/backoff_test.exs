defmodule JobQueue.BackoffTest do
  use ExUnit.Case, async: true

  alias JobQueue.Backoff

  doctest JobQueue.Backoff

  test "zpoždění se s každým pokusem zdvojnásobí" do
    delays = Enum.map(1..6, &Backoff.delay(&1, base_ms: 100, max_ms: 100_000))
    assert delays == [100, 200, 400, 800, 1_600, 3_200]
  end

  test "zpoždění je shora omezené" do
    assert Backoff.delay(20, base_ms: 100, max_ms: 5_000) == 5_000
    # ani obří číslo pokusu nepřeteče
    assert Backoff.delay(10_000, base_ms: 100, max_ms: 5_000) == 5_000
  end

  test "jitter rozprostře zpoždění v daném rozsahu" do
    samples =
      for _i <- 1..2_000, do: Backoff.delay(3, base_ms: 1_000, max_ms: 60_000, jitter: 0.1)

    assert Enum.min(samples) >= 3_600
    assert Enum.max(samples) <= 4_400
    # rozptyl opravdu je a je zhruba symetrický kolem 4 000
    assert length(Enum.uniq(samples)) > 100
    assert_in_delta Enum.sum(samples) / length(samples), 4_000, 40
  end

  test "pokus musí být kladné celé číslo" do
    assert_raise FunctionClauseError, fn -> Backoff.delay(0) end
  end
end
