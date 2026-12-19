import os
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.futures import wait
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner

from calango import armazenamento
from calango.clima import ErroClima, coletar, simular
from calango.regras import carteira, chave, decidir, limite_excedido, municipios

FUSO = ZoneInfo("America/Sao_Paulo")
SECRET = "openweathermap-api-key"
Modo = Literal["real", "demo-sucesso", "demo-falha"]


@task(retries=2, retry_delay_seconds=[2, 4], persist_result=False,
      task_run_name="capturar-{municipio[municipio]}")
def capturar(municipio: dict, data: str, modo: Modo, indice: int):
    referencia = date.fromisoformat(data)
    if modo == "real":
        try:
            segredo = Secret.load(SECRET).get()
        except Exception:
            raise ErroClima("Secret Block do OpenWeatherMap indisponível.") from None
        if not isinstance(segredo, str) or not segredo.strip():
            raise ErroClima("Secret Block do OpenWeatherMap vazio.")
        resultado = coletar(municipio, referencia, segredo.strip())
    else:
        resultado = simular(indice, referencia, modo)
    return {**municipio, **resultado, "capturado_em": datetime.now(FUSO).isoformat()}


@flow(name="coleta-climatica", task_runner=ThreadPoolTaskRunner(max_workers=8),
      persist_result=False)
def coleta(modo: Modo = "real"):
    log = get_run_logger()
    origem = str(flow_run.id)
    hoje = datetime.now(FUSO).date()
    referencia = flow_run.scheduled_start_time.astimezone(FUSO).date()
    if modo == "real" and referencia != hoje:
        raise ValueError("Coleta real atrasada para outro dia: as APIs retornam condições atuais.")
    data = referencia.isoformat()
    apolices = carteira(Path(os.getenv("CALANGO_CARTEIRA", "/app/carteira.csv")))
    cidades = municipios(apolices)
    log.info("Modo=%s | data=%s | %s apólices | %s municípios", modo, data, len(apolices), len(cidades))
    pendentes = [capturar.submit(cidade, data, modo, i) for i, cidade in enumerate(cidades)]
    wait(pendentes)
    resultados = {}
    falhas = 0
    for municipio, futuro in zip(cidades, pendentes):
        id_municipio = chave(municipio)
        try:
            resultado = futuro.result()
        except Exception as erro:
            falhas += 1
            motivo = str(erro) if isinstance(erro, ErroClima) else "A tarefa de captura não concluiu."
            log.warning("%s falhou após as tentativas: %s", id_municipio, motivo)
            resultado = {**municipio, "status": "falha", "motivo": motivo}
        if resultado["status"] == "suspeito":
            log.warning("%s suspeito: diferença de %s °C", id_municipio,
                        resultado["diferenca_temperatura_c"])
        resultados[id_municipio] = resultado
    apta = not limite_excedido(falhas, len(cidades))
    pasta = armazenamento.gravar_coleta({"origem": origem, "data_referencia": data, "modo": modo,
        "gravado_em": datetime.now(FUSO).isoformat(), "apta": apta, "falhas": falhas,
        "municipios": resultados, "carteira": apolices})
    log.info("Falhas: %s/%s | snapshot: %s", falhas, len(cidades), pasta / "coleta.json")
    if not apta:
        raise RuntimeError(f"{falhas}/{len(cidades)} municípios com falha: acima de 20%.")
    # Até 20% de falhas, a coleta precisa terminar como Completed.
    return origem


@task(persist_result=False)
def calcular_decisoes(documento):
    return [decidir(a, documento["municipios"][chave(a)]) for a in documento["carteira"]]


@flow(name="decisao-apolices", persist_result=False)
def indenizacao(origem: str):
    log = get_run_logger()
    pasta, documento = armazenamento.ler_coleta(origem)
    decisoes = calcular_decisoes(documento)
    id_run = str(flow_run.id)
    saida = pasta / "decisoes" / f"{id_run}.json"
    armazenamento.salvar(saida, {"data_referencia": documento["data_referencia"],
        "modo": documento["modo"], "origem": documento["origem"], "execucao": id_run,
        "contagens": dict(Counter(d["decisao"] for d in decisoes)), "apolices": decisoes})
    for d in decisoes:
        if d["decisao"] != "sem_acao":
            log.info("%s | %s | %s | indenização=%s", d["apolice"], d["municipio"],
                     d["decisao"], d["valor_indenizacao"] or "-")
    log.info("Modo=%s | resultados=%s | %s", documento["modo"],
             dict(Counter(d["decisao"] for d in decisoes)), saida)
    return str(saida)
