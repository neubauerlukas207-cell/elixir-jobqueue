defmodule JobQueue.Backoff do
  @moduledoc """
  Exponenciální backoff mezi pokusy.

  Zpoždění po `n`-tém neúspěšném pokusu je `base_ms * 2^(n-1)`, shora omezené
  `max_ms`. Volitelný `jitter` (např. `0.1` = ±10 %) rozprostře opakování
  v čase, aby se po výpadku všechny úlohy nevrátily ve stejnou chvíli.
  """

  @type opts :: [base_ms: pos_integer(), max_ms: pos_integer(), jitter: float()]

  @doc """
  Vrátí zpoždění v milisekundách před dalším pokusem.

      iex> Enum.map(1..5, &JobQueue.Backoff.delay(&1, base_ms: 100, max_ms: 1_000))
      [100, 200, 400, 800, 1000]
  """
  @spec delay(pos_integer(), opts()) :: non_neg_integer()
  def delay(attempt, opts \\ []) when is_integer(attempt) and attempt >= 1 do
    base = Keyword.get(opts, :base_ms, 1_000)
    max = Keyword.get(opts, :max_ms, 300_000)
    jitter = Keyword.get(opts, :jitter, 0.0)

    # Mocninu omezíme dřív, než přeteče do obřích čísel.
    exponential = min(base * Integer.pow(2, min(attempt - 1, 40)), max)
    with_jitter(exponential, jitter)
  end

  defp with_jitter(delay, jitter) when jitter <= 0, do: delay

  defp with_jitter(delay, jitter) do
    spread = round(delay * jitter)
    max(delay - spread + :rand.uniform(2 * spread + 1) - 1, 0)
  end
end
