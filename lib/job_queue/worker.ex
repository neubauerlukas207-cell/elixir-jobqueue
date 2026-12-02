defmodule JobQueue.Worker do
  @moduledoc """
  Chování (behaviour) modulu, který vykonává úlohy.

      defmodule MyApp.SendEmail do
        @behaviour JobQueue.Worker

        @impl true
        def perform(%JobQueue.Job{args: %{"to" => to}}) do
          case Mailer.deliver(to) do
            :ok -> :ok
            {:error, reason} -> {:error, reason}
          end
        end
      end

  `perform/1` dostane celou úlohu (včetně `attempt`). Vrácení `:ok` nebo
  `{:ok, výsledek}` znamená úspěch. `{:error, důvod}`, výjimka, `throw` i `exit`
  znamenají neúspěšný pokus – úloha se zopakuje s backoffem, po posledním
  pokusu skončí v dead-letter frontě. Když proces workeru spadne nebo úloha
  překročí `timeout`, worker se ukončí, supervisor spustí nový a úloha se také
  zopakuje.
  """

  @callback perform(JobQueue.Job.t()) :: :ok | {:ok, term()} | {:error, term()}
end
