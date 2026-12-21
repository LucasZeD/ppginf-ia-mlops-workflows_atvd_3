"""Clientes das duas fontes climáticas com tratamento de erro sem vazamento da chave.

O método raise_for_status() do requests gera uma mensagem com a URL completa,
o que inclui o parâmetro appid do OpenWeatherMap. O mesmo ocorre com exceções
de conexão, cujo texto traz o caminho e a query string. Por isso, nenhuma
exceção do requests é propagada: cada falha é convertida em uma exceção
própria, com mensagem montada a partir de dados não sensíveis, e a cadeia
original é descartada com "from None" para que o traceback registrado pelo
Prefect não a reproduza.
"""

from datetime import date, datetime

import requests

from calango.config import DIAS_HISTORICO, DIAS_PREVISAO, FUSO, TIMEOUT_HTTP_S

URL_OPEN_METEO = "https://api.open-meteo.com/v1/forecast"
URL_OPENWEATHERMAP = "https://api.openweathermap.org/data/2.5/weather"


class ErroTransitorio(Exception):
    """Falha que pode desaparecer em nova tentativa (rede, HTTP 429 ou 5xx)."""


class ErroPermanente(Exception):
    """Falha que se repetiria em nova tentativa (chave inválida, HTTP 4xx, dado incompleto)."""


def _requisitar(fonte: str, municipio: str, url: str, parametros: dict) -> dict:
    """Executar o GET e classificar a falha sem expor URL nem parâmetros."""
    try:
        resposta = requests.get(url, params=parametros, timeout=TIMEOUT_HTTP_S)
    except requests.RequestException as erro:
        # Registrar somente o tipo da exceção, pois a mensagem contém a URL.
        raise ErroTransitorio(
            f"{fonte}: falha de comunicação ao consultar {municipio} "
            f"({type(erro).__name__})"
        ) from None

    codigo = resposta.status_code
    # Limite de requisições e erro do servidor tendem a ser passageiros e
    # justificam novas tentativas. Os demais 4xx (401 chave inválida, 400
    # coordenada inválida, 404) se repetiriam e apenas atrasariam a coleta.
    if codigo == 429 or codigo >= 500:
        raise ErroTransitorio(f"{fonte}: HTTP {codigo} ao consultar {municipio}")
    if codigo >= 400:
        raise ErroPermanente(f"{fonte}: HTTP {codigo} ao consultar {municipio}")

    try:
        return resposta.json()
    except ValueError:
        raise ErroTransitorio(
            f"{fonte}: resposta não JSON ao consultar {municipio}"
        ) from None


def consultar_open_meteo(municipio: dict) -> dict:
    """Obter acumulado dos 30 dias anteriores, previsão de 7 dias e temperatura atual.

    Uma única chamada atende aos dois períodos: past_days=30 devolve os 30 dias
    anteriores a hoje e forecast_days=7 devolve hoje e os 6 dias seguintes.
    A série diária, portanto, tem 37 posições; as 30 primeiras formam o
    acumulado e as 7 últimas, a previsão. O parâmetro timezone alinha o corte
    dos dias ao fuso do produtor.
    """
    parametros = {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": DIAS_HISTORICO,
        "forecast_days": DIAS_PREVISAO,
        "timezone": "America/Sao_Paulo",
    }
    dados = _requisitar("Open-Meteo", municipio["nome"], URL_OPEN_METEO, parametros)

    try:
        datas = dados["daily"]["time"]
        chuva = dados["daily"]["precipitation_sum"]
        temperatura = dados["current"]["temperature_2m"]
    except (KeyError, TypeError):
        raise ErroPermanente(
            f"Open-Meteo: resposta sem os campos esperados para {municipio['nome']}"
        ) from None

    esperado = DIAS_HISTORICO + DIAS_PREVISAO
    if len(chuva) != esperado or len(datas) != esperado:
        raise ErroPermanente(
            f"Open-Meteo: série com {len(chuva)} dias para {municipio['nome']}, "
            f"esperados {esperado}"
        )
    # Um dia sem medição chega como null. Somar a série ignorando o valor
    # reduziria o acumulado artificialmente e poderia disparar uma indenização
    # indevida, situação análoga à da estação com defeito. O município é
    # tratado como falha e as apólices seguem para conferência manual.
    if temperatura is None or any(valor is None for valor in chuva):
        raise ErroPermanente(
            f"Open-Meteo: série com dias sem medição para {municipio['nome']}"
        )

    # Conferir que a primeira data da previsão é o dia corrente no fuso local,
    # o que confirma que o corte entre passado e futuro está na posição 30.
    hoje = datetime.now(FUSO).date()
    if date.fromisoformat(datas[DIAS_HISTORICO]) != hoje:
        raise ErroTransitorio(
            f"Open-Meteo: série de {municipio['nome']} não inicia a previsão em {hoje}"
        )

    return {
        "temperatura_c": float(temperatura),
        "chuva_30d_mm": round(sum(chuva[:DIAS_HISTORICO]), 1),
        "chuva_prev_7d_mm": round(sum(chuva[DIAS_HISTORICO:]), 1),
        # Guardar a série diária e o horário da leitura para auditoria.
        "serie": dict(zip(datas, chuva)),
        "horario_leitura": dados["current"].get("time"),
    }


def consultar_openweathermap(municipio: dict, chave: str) -> dict:
    """Obter a temperatura atual do OpenWeatherMap em graus Celsius."""
    parametros = {
        "lat": municipio["latitude"],
        "lon": municipio["longitude"],
        "appid": chave,
        "units": "metric",
    }
    dados = _requisitar(
        "OpenWeatherMap", municipio["nome"], URL_OPENWEATHERMAP, parametros
    )
    try:
        temperatura = float(dados["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise ErroPermanente(
            f"OpenWeatherMap: resposta sem temperatura para {municipio['nome']}"
        ) from None
    return {
        "temperatura_c": temperatura,
        # A resposta não contém a chave; os campos abaixo identificam a
        # estação e o instante da medição para eventual contestação.
        "estacao": dados.get("name"),
        "instante_medicao_utc": dados.get("dt"),
    }
