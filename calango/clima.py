"""Chamadas meteorológicas. Erros não carregam URL, chave ou corpo da resposta."""
import json
from datetime import date, timedelta
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

from .regras import numero

METEO = "https://api.open-meteo.com/v1/forecast"
OWM = "https://api.openweathermap.org/data/2.5/weather"


class ErroClima(Exception):
    pass


def consultar(fonte, endpoint, parametros):
    try:
        with urlopen(f"{endpoint}?{urlencode(parametros)}", timeout=15) as resposta:
            return json.load(resposta)
    except HTTPError as e:
        # A URL pode conter a chave da API.
        raise ErroClima(f"{fonte}: HTTP {e.code}") from None
    except (URLError, OSError, ValueError):
        raise ErroClima(f"{fonte}: resposta indisponível ou inválida") from None


def interpretar_meteo(resposta, referencia):
    dias = resposta["daily"]["time"]
    valores = resposta["daily"]["precipitation_sum"]
    if len(dias) != len(valores) or len(set(dias)) != len(dias):
        raise ValueError("Calendário de precipitação inválido.")
    por_dia = dict(zip(dias, valores))
    serie = {}
    for offset in range(-30, 7):
        dia = (referencia + timedelta(days=offset)).isoformat()
        valor = numero(por_dia.get(dia))
        if valor < 0:
            raise ValueError("Precipitação negativa.")
        serie[dia] = valor
    instante = resposta["current"]["time"]
    if date.fromisoformat(instante[:10]) != referencia:
        raise ValueError("Temperatura do Open-Meteo fora da data de referência.")
    data = referencia.isoformat()
    return {
        "chuva_30d_mm": str(sum(v for d, v in serie.items() if d < data)),
        "previsao_7d_mm": str(sum(v for d, v in serie.items() if d >= data)),
        "serie_precipitacao_mm": {d: str(v) for d, v in serie.items()},
        "open_meteo_horario_local": instante,
        "open_meteo_temperatura_c": str(numero(resposta["current"]["temperature_2m"])),
    }


def coletar(municipio, referencia, chave_api):
    lat, lon = municipio["latitude"], municipio["longitude"]
    meteo = consultar("Open-Meteo", METEO, {
        "latitude": lat, "longitude": lon, "past_days": 30, "forecast_days": 7,
        "daily": "precipitation_sum", "current": "temperature_2m", "timezone": "America/Sao_Paulo",
    })
    owm = consultar("OpenWeatherMap", OWM, {"lat": lat, "lon": lon, "appid": chave_api,
                                            "units": "metric"})
    try:
        dados = interpretar_meteo(meteo, referencia)
        return combinar(dados, owm["main"]["temp"], int(owm["dt"]))
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ErroClima("Payload meteorológico incompleto ou inválido.") from None


def combinar(dados, temperatura_owm, horario_owm):
    temperatura = numero(temperatura_owm)
    diferenca = abs(temperatura - numero(dados["open_meteo_temperatura_c"]))
    return {**dados, "openweathermap_temperatura_c": str(temperatura),
            "openweathermap_horario_unix": horario_owm, "diferenca_temperatura_c": str(diferenca),
            "status": "suspeito" if diferenca > 3 else "ok"}


def simular(indice, referencia, modo):
    """Amostras determinísticas, sem uso de rede, identificadas em log e no JSON."""
    from decimal import Decimal
    from time import sleep

    sleep(1)
    if (modo == "demo-sucesso" and indice == 1) or (modo == "demo-falha" and indice < 5):
        raise ErroClima("Falha simulada para demonstrar retentativa e tolerância.")
    chuva = Decimal(50 if indice % 3 == 0 else 175 if indice % 3 == 1 else 230)
    dias = [(referencia + timedelta(days=i)).isoformat() for i in range(-30, 7)]
    resposta = {"daily": {"time": dias, "precipitation_sum": [0] * 29 + [chuva] + [0] * 7},
                "current": {"time": referencia.isoformat() + "T06:00", "temperature_2m": 20}}
    return combinar(interpretar_meteo(resposta, referencia), 24 if indice == 2 else 21, None)
