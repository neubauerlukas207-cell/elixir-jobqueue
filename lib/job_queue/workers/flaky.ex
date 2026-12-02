defmodule JobQueue.Workers.Flaky do
  @moduledoc """
  Ukázkový worker: selže, dokud není pokus číslo `args["succeed_on"]` (výchozí 3).
  S velkým `succeed_on` skončí úloha v dead-letter frontě.
  """
  @behaviour JobQueue.Worker

  @impl true
  def perform(%JobQueue.Job{args: args, attempt: attempt}) do
    succeed_on = Map.get(args, "succeed_on", 3)

    if attempt >= succeed_on do
      {:ok, attempt}
    else
      {:error, "pokus #{attempt} selhal (uspěje až pokus #{succeed_on})"}
    end
  end
end
