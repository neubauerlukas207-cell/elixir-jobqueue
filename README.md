# elixir-jobqueue

[![CI](https://github.com/neubauerlukas207-cell/elixir-jobqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/neubauerlukas207-cell/elixir-jobqueue/actions/workflows/ci.yml)

Perzistentní fronta úloh v Elixiru nad OTP. Úlohy zpracovává **pool workerů pod `DynamicSupervisor`em**, podporuje **priority, plánované úlohy, opakování s exponenciálním backoffem, timeouty a dead-letter frontu**. Stav ukládá do **DETS**, takže po restartu aplikace (i po pádu) se rozpracované úlohy obnoví. Vydává **telemetry** eventy a má malé **HTTP API** (Plug + Bandit).

```
$ curl -s -X POST localhost:4000/jobs -H 'content-type: application/json' \
       -d '{"worker": "flaky", "args": {"succeed_on": 99}, "max_attempts": 3}'
{"id":"9f1c2a7d4be03e15","state":"available","priority":5,"attempt":0,"max_attempts":3, ...}

$ curl -s localhost:4000/jobs/9f1c2a7d4be03e15 | jq '{state, attempt, errors: [.errors[].message]}'
{
  "state": "dead",
  "attempt": 3,
  "errors": [
    "pokus 3 selhal (uspěje až pokus 99)",
    "pokus 2 selhal (uspěje až pokus 99)",
    "pokus 1 selhal (uspěje až pokus 99)"
  ]
}

$ curl -s localhost:4000/stats
{"available":0,"completed":12,"dead":1,"executing":0,"idle_workers":10,"retryable":0,"scheduled":2,"workers":10}
```

Log aplikace (výchozí handler telemetry):

```
[info] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 zařazena (priorita 5)
[info] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 start, pokus 1/3
[warning] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 selhala (error): pokus 1 selhal (uspěje až pokus 99), další pokus za 1043 ms
[info] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 start, pokus 2/3
[warning] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 selhala (error): pokus 2 selhal (uspěje až pokus 99), další pokus za 1958 ms
[info] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 start, pokus 3/3
[warning] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 selhala (error): pokus 3 selhal (uspěje až pokus 99)
[error] [JobQueue] JobQueue.Workers.Flaky 9f1c2a7d4be03e15 přesunuta do dead-letter fronty
```

## Použití z kódu

```elixir
defmodule MyApp.SendEmail do
  @behaviour JobQueue.Worker

  @impl true
  def perform(%JobQueue.Job{args: %{"to" => to}, attempt: attempt}) do
    case Mailer.deliver(to) do
      :ok -> :ok
      {:error, reason} -> {:error, reason}   # zopakuje se s backoffem
    end
  end
end

{:ok, job} = JobQueue.enqueue(MyApp.SendEmail, %{"to" => "a@example.com"}, priority: 0)
JobQueue.enqueue(MyApp.Report, %{}, schedule_in: :timer.minutes(5), max_attempts: 3, timeout: 60_000)

JobQueue.get(job.id)        # {:ok, %JobQueue.Job{state: :completed, ...}}
JobQueue.stats()            # počty podle stavu + workery
JobQueue.dead_letters()     # úlohy, kterým došly pokusy
JobQueue.retry(id)          # vrátí úlohu z dead-letter fronty
JobQueue.resize(20)         # změní velikost poolu
```

Priorita je 0–9, **nižší číslo = dřív** (při shodě rozhoduje pořadí zařazení). `perform/1` vrací `:ok` / `{:ok, výsledek}`; `{:error, důvod}`, výjimka, `throw` i `exit` jsou neúspěšný pokus.

## Architektura

Každá instance fronty je supervizní strom se strategií `:rest_for_one`:

```
JobQueue.AppSupervisor
├── Registry (JobQueue.Registry)          jména procesů všech instancí
├── JobQueue (Supervisor, :rest_for_one)
│   ├── JobQueue.Queue                    dispečer – jediný proces, který mění stav úloh, vlastní DETS
│   ├── DynamicSupervisor                 pool workerů (JobQueue.Runner, restart: :permanent)
│   └── JobQueue.Pool                     udržuje počet workerů, umí resize
└── Bandit → JobQueue.API                 HTTP API
```

```
enqueue ─► Queue ──zápis do DETS──► ready (gb_sets podle {priorita, pořadí})
                │                     ▲
                │  scheduled ──tick──┘   (gb_sets podle {run_at, pořadí}, jeden časovač)
                ▼
     volný Runner ◄── {:perform, ref, job} ──  timeout: Process.send_after
                │
                └── {:done, ref, výsledek} ──► :completed │ :retryable (backoff) │ :dead
```

- **Dispečer** (`queue.ex`) drží úlohy v paměti a každou změnu stavu nejdřív zapíše do DETS. Připravené úlohy jsou v `:gb_sets` seřazené podle `{priorita, pořadí}`, naplánované podle `{run_at, pořadí}` s jediným časovačem na nejbližší z nich (token ve zprávě odliší zrušený časovač).
- **Workery** (`runner.ex`) jsou dlouho žijící procesy pod `DynamicSupervisor`em. Po startu se samy přihlásí dispečerovi, ten je monitoruje. Výjimky z úlohy zachytí a ohlásí jako chybu.
- **Pád workera** – když proces workera skončí (úloha ho zabije, spadne propojený proces), dispečer dostane `:DOWN`, pokus zapíše jako `:crash` a naplánuje další; supervisor mezitím spustí nového workera, který se přihlásí sám.
- **Timeout** – při přidělení úlohy se nastaví `Process.send_after`. Když vyprší, dispečer workera ukončí (`Process.exit(pid, :kill)`) – jinak úlohu přerušit nejde – a pokus zapíše jako `:timeout`.
- **Backoff** (`backoff.ex`) – `base · 2^(n−1)`, shora omezený, s volitelným jitterem (výchozí ±10 %).
- **Dead-letter fronta** – úloha, které došly pokusy, má stav `:dead` a celou historii chyb; `retry/1` (nebo `POST /jobs/:id/retry`) ji vrátí do fronty.
- **Perzistence** (`store.ex`) – DETS tabulka `{id, úloha}`. Po startu dispečer načte všechny úlohy: naplánované a čekající pokračují, úloha, která zrovna běžela (pád nebo vypnutí), se počítá jako přerušený pokus (`:interrupted`) a jde znovu do fronty. Sémantika je tedy *at-least-once*.

### Telemetry

| Event | Měření | Metadata |
|---|---|---|
| `[:job_queue, :job, :enqueue]` | `system_time` | `queue`, `job` |
| `[:job_queue, :job, :start]` | `system_time`, `queue_time` (ms) | `queue`, `job` |
| `[:job_queue, :job, :stop]` | `duration` | `queue`, `job`, `result` |
| `[:job_queue, :job, :exception]` | `duration` | `queue`, `job`, `kind`, `reason`, `retry_in` |
| `[:job_queue, :job, :dead]` | `system_time` | `queue`, `job` |

### HTTP API

| Metoda | Cesta | Popis |
|---|---|---|
| `GET` | `/health` | kontrola, že server běží |
| `POST` | `/jobs` | zařadí úlohu (`worker`, `args`, `priority`, `schedule_in`, `max_attempts`, `timeout`) → `201` |
| `GET` | `/jobs?state=dead` | výpis úloh, volitelně podle stavu |
| `GET` | `/jobs/:id` | stav úlohy včetně historie chyb |
| `POST` | `/jobs/:id/retry` | vrátí úlohu z dead-letter fronty (`409`, když v ní není) |
| `GET` | `/stats` | počty úloh podle stavu, počet workerů |

`worker` je jméno z konfigurace `:api_workers` (ukázkové `echo`, `sleep`, `flaky`) – přes API nejde spustit libovolný modul. Chybný JSON vrací `400`, neplatná data `422` s popisem chyby.

## Spuštění

Potřeba je Erlang/OTP 27 a Elixir 1.17.

```bash
mix deps.get
mix run --no-halt                     # HTTP API na portu 4000, data v ./data
PORT=8080 JOB_QUEUE_DATA_DIR=/tmp/q JOB_QUEUE_CONCURRENCY=4 mix run --no-halt
iex -S mix                            # interaktivně: JobQueue.enqueue(JobQueue.Workers.Echo, %{"a" => 1})
```

## Testy

```bash
mix test                              # 32 testů + 1 doctest
mix format --check-formatted
mix credo --strict
```

Každý test si spouští vlastní instanci fronty s vlastním adresářem, takže běží souběžně.

- **Pád workera** – úloha při prvním pokusu zabije svůj proces; test ověří, že supervisor workera nahradil (starý pid je mrtvý a v poolu není, pool má zase plný počet), úloha proběhla podruhé a v historii má chybu `:crash`.
- **Timeout** – úloha spí 5 s s limitem 50 ms; worker je ukončen, nahrazen, úloha se zopakuje a skončí v dead-letter frontě se dvěma chybami `:timeout`.
- **Pořadí priorit** – jediný worker se zablokuje, nahromadí se úlohy s různými prioritami a po odblokování musí proběhnout v pořadí podle priority a pak podle pořadí zařazení.
- **Backoff** – úloha selhává; měří se skutečné mezery mezi pokusy (40, 80, 160 ms) a kontroluje telemetry (`retry_in`, `:dead`). Jednotkové testy backoffu včetně stropu a rozložení jitteru.
- **Obnova po restartu** – zastavení a nový start instance nad stejnými daty (naplánované, hotové i mrtvé úlohy jsou beze změny), tvrdý pád dispečera (`:kill`) uprostřed běžící úlohy (úloha se po restartu dokončí druhým pokusem s chybou `:interrupted`) a restart celé aplikace.
- **Souběh** – 1000 úloh zařazených z 50 souběžných procesů na 8 workerů; každá musí proběhnout právě jednou, žádná navíc, a práce se musí rozdělit mezi víc workerů.
- **HTTP API** – přes `Plug.Test`: zařazení, stav, validace (400/422), dead-letter výpis a retry, 404/409.

CI navíc spustí aplikaci, přes `curl` zařadí úspěšnou, padající a naplánovanou úlohu, počká na jejich stavy, aplikaci restartuje a ověří, že úlohy i statistiky přežily ([`scripts/smoke.sh`](scripts/smoke.sh)).

Že testy opravdu hlídají, jsem ověřil zanesenými chybami: otočené pořadí priorit zachytil test pořadí, přesun přerušené úlohy rovnou do dead-letter fronty místo nového pokusu zachytil test pádu dispečera.

## Omezení a další kroky

- Jeden uzel: dispečer je jediný proces, takže propustnost omezuje on a zápisy do DETS (tisíce úloh za sekundu stačí, desítky tisíc ne). Pro víc uzlů by byla potřeba sdílená databáze (PostgreSQL jako Oban) nebo distribuovaný konsenzus.
- DETS soubor má limit 2 GB a hotové úlohy se zatím nemažou – chybí pravidelné čištění starých úloh.
- Sémantika je *at-least-once*: úloha přerušená pádem proběhne znovu, takže by měla být idempotentní.
- Další kroky: více pojmenovaných front s vlastními limity souběhu, unikátní úlohy, cron plánování, metriky přes `telemetry_metrics`.
