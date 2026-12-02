defmodule JobQueue.Store do
  @moduledoc """
  Perzistence úloh v DETS (diskové tabulce z OTP).

  Každá změna stavu úlohy se hned zapíše (`{id, job}`), DETS data na disk
  propisuje nejpozději po `auto_save` milisekundách a při zavření tabulky.
  Po pádu procesu DETS soubor při dalším otevření sám opraví.
  """

  alias JobQueue.Job

  @file_name "jobs.dets"

  @doc "Otevře (nebo založí) tabulku `name` v adresáři `dir`."
  @spec open(atom(), Path.t()) :: {:ok, atom()} | {:error, term()}
  def open(name, dir) do
    File.mkdir_p!(dir)
    path = dir |> Path.join(@file_name) |> String.to_charlist()
    :dets.open_file(name, file: path, type: :set, auto_save: 500)
  end

  @spec put(atom(), Job.t()) :: :ok
  def put(table, %Job{} = job), do: :ok = :dets.insert(table, {job.id, job})

  @doc "Všechny uložené úlohy."
  @spec all(atom()) :: [Job.t()]
  def all(table) do
    :dets.foldl(fn {_id, job}, acc -> [job | acc] end, [], table)
  end

  @spec close(atom()) :: :ok | {:error, term()}
  def close(table), do: :dets.close(table)
end
