import json
import os
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID


def base():
    return Path(os.getenv("CALANGO_DATA", "/dados"))


def salvar(caminho, dados):
    caminho.parent.mkdir(parents=True, exist_ok=True)
    temporario = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=caminho.parent,
                                delete=False) as arquivo:
            temporario = Path(arquivo.name)
            json.dump(dados, arquivo, ensure_ascii=False, indent=2, allow_nan=False)
            arquivo.write("\n")
        temporario.replace(caminho)
    finally:
        if temporario and temporario.exists():
            temporario.unlink()


def pasta_rodada(data, origem):
    return base() / "rodadas" / date.fromisoformat(data).isoformat() / str(UUID(origem))


def gravar_coleta(documento):
    origem = str(UUID(documento["origem"]))
    referencia = documento["data_referencia"]
    pasta = pasta_rodada(referencia, origem)
    salvar(pasta / "coleta.json", documento)
    salvar(base() / "indice" / f"{origem}.json", {"data_referencia": referencia})
    return pasta


def ler_coleta(origem):
    origem = str(UUID(origem.removeprefix("prefect.flow-run.")))
    with (base() / "indice" / f"{origem}.json").open(encoding="utf-8") as arquivo:
        referencia = json.load(arquivo)["data_referencia"]
    pasta = pasta_rodada(referencia, origem)
    with (pasta / "coleta.json").open(encoding="utf-8") as arquivo:
        dados = json.load(arquivo)
    if dados["origem"] != origem or dados["data_referencia"] != referencia:
        raise ValueError("Snapshot não corresponde à execução solicitada.")
    if not dados["apta"]:
        raise ValueError("A coleta não está apta a gerar decisões.")
    return pasta, dados
