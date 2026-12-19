import csv
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


def numero(valor):
    if valor is None or isinstance(valor, bool):
        raise ValueError("Número ausente ou inválido.")
    try:
        n = Decimal(str(valor))
    except ArithmeticError:
        raise ValueError("Número inválido.") from None
    if not n.is_finite():
        raise ValueError("Número não finito.")
    return n


def chave(registro):
    return f"{registro['uf']}/{registro['municipio']}"


def carteira(caminho: Path):
    campos = {"apolice", "municipio", "uf", "latitude", "longitude", "cultura",
              "limite_chuva_mm", "valor_segurado", "fator"}
    with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        if not campos.issubset(leitor.fieldnames or []):
            raise ValueError("Cabeçalho inválido na carteira.")
        apolices = list(leitor)
    ids = set()
    for linha in apolices:
        if not all(linha.get(campo, "").strip() for campo in campos):
            raise ValueError("Carteira com campo vazio.")
        if linha["apolice"] in ids:
            raise ValueError("Apólice duplicada.")
        ids.add(linha["apolice"])
        lat, lon = numero(linha["latitude"]), numero(linha["longitude"])
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError("Coordenadas inválidas.")
        if (numero(linha["limite_chuva_mm"]) <= 0 or numero(linha["valor_segurado"]) <= 0
                or not 0 < numero(linha["fator"]) <= 1):
            raise ValueError("Limite, valor segurado ou fator inválido.")
    if not apolices:
        raise ValueError("Carteira sem apólices.")
    return apolices


def municipios(apolices):
    distintos = {}
    for linha in apolices:
        item = {k: linha[k] for k in ("municipio", "uf", "latitude", "longitude")}
        anterior = distintos.setdefault(chave(linha), item)
        if any(numero(item[c]) != numero(anterior[c]) for c in ("latitude", "longitude")):
            raise ValueError(f"Coordenadas divergentes para {chave(linha)}.")
    return list(distintos.values())


def limite_excedido(falhas, total):
    return falhas * 5 > total


def decidir(apolice, clima):
    status = clima["status"]
    valor = None
    if status in {"falha", "suspeito"}:
        decisao = "conferencia_manual"
        motivo = "coleta indisponivel" if status == "falha" else "temperaturas divergentes"
    elif status == "ok":
        chuva = numero(clima["chuva_30d_mm"])
        previsao = numero(clima["previsao_7d_mm"])
        limite = numero(apolice["limite_chuva_mm"])
        if chuva < limite:
            decisao, motivo = "indenizacao", "acumulado abaixo do limite"
            calculo = numero(apolice["valor_segurado"]) * numero(apolice["fator"])
            valor = str(calculo.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        elif chuva <= limite * Decimal("1.2") and previsao < 5:
            decisao, motivo = "alerta", "perto do limite e previsao abaixo de 5 mm"
        else:
            decisao, motivo = "sem_acao", "criterios nao atendidos"
    else:
        raise ValueError("Status climático desconhecido.")
    return {**apolice, "status_clima": status, "decisao": decisao, "motivo": motivo,
            "chuva_30d_mm": clima.get("chuva_30d_mm"),
            "previsao_7d_mm": clima.get("previsao_7d_mm"), "valor_indenizacao": valor}
