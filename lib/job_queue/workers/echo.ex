defmodule JobQueue.Workers.Echo do
  @moduledoc "Ukázkový worker: vrátí své argumenty jako výsledek."
  @behaviour JobQueue.Worker

  @impl true
  def perform(%JobQueue.Job{args: args}), do: {:ok, args}
end
