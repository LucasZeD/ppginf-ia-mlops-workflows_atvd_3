"""Regras de negócio puras, sem dependência de Prefect, rede ou banco.

Isolar as regras em funções puras permite testá-las com pytest e reutilizá-las
em reprocessamentos sem subir a infraestrutura.
"""

from decimal import ROUND_HALF_UP, Decimal

from calango.config import (
    LIMIAR_DIVERGENCIA_C,
    MARGEM_ALERTA,
    PREVISAO_ALERTA_MM,
)

OK = "ok"
SUSPEITO = "suspeito"
FALHA = "falha"

INDENIZACAO = "indenizacao"
ALERTA = "alerta"
CONFERENCIA = "conferencia_manual"
SEM_ACAO = "sem_acao"


def avaliar_municipio(
    municipio: dict,
    open_meteo: dict | None,
    openweathermap: dict | None,
    erros: list[str],
) -> dict:
    """Combinar as duas fontes de um município e classificar a situação.

    A falha de qualquer fonte impede a conferência cruzada e, por isso,
    classifica o município como falha. Com as duas leituras disponíveis, a
    divergência acima de 3 °C indica que ao menos uma estação ou modelo não
    representa o local, e o município passa a ser suspeito.
    """
    registro = {
        "municipio": municipio["nome"],
        "uf": municipio["uf"],
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "chuva_30d_mm": None,
        "chuva_prev_7d_mm": None,
        "temp_open_meteo_c": None,
        "temp_openweathermap_c": None,
        "divergencia_c": None,
        "situacao": FALHA,
        "motivo": "; ".join(erros) or None,
        "dados_brutos": {"open_meteo": open_meteo, "openweathermap": openweathermap},
    }
    if open_meteo:
        registro["chuva_30d_mm"] = open_meteo["chuva_30d_mm"]
        registro["chuva_prev_7d_mm"] = open_meteo["chuva_prev_7d_mm"]
        registro["temp_open_meteo_c"] = open_meteo["temperatura_c"]
    if openweathermap:
        registro["temp_openweathermap_c"] = openweathermap["temperatura_c"]

    if open_meteo is None or openweathermap is None:
        return registro

    divergencia = abs(open_meteo["temperatura_c"] - openweathermap["temperatura_c"])
    registro["divergencia_c"] = round(divergencia, 2)
    if divergencia > LIMIAR_DIVERGENCIA_C:
        registro["situacao"] = SUSPEITO
        registro["motivo"] = (
            f"divergência de {divergencia:.1f} °C entre as fontes "
            f"(limite {LIMIAR_DIVERGENCIA_C:.0f} °C)"
        )
    else:
        registro["situacao"] = OK
        registro["motivo"] = None
    return registro


def decidir_apolice(apolice: dict, municipio: dict | None) -> dict:
    """Aplicar as regras de indenização, alerta e conferência a uma apólice.

    A ordem das verificações segue a prioridade do negócio: primeiro a
    qualidade do dado (conferência manual), depois o gatilho (indenização) e
    por fim a proximidade do gatilho (alerta).
    """
    decisao = {
        "apolice": apolice["apolice"],
        "municipio": apolice["municipio"],
        "cultura": apolice["cultura"],
        "limite_chuva_mm": apolice["limite_chuva_mm"],
        "valor_segurado": apolice["valor_segurado"],
        "fator": apolice["fator"],
        "chuva_30d_mm": None,
        "chuva_prev_7d_mm": None,
        "decisao": CONFERENCIA,
        "valor_indenizacao": 0.0,
        "motivo": None,
    }

    # Apólices de município suspeito ou com falha não geram indenização nem
    # alerta. Pagar sobre dado não conferido foi a origem do pagamento
    # indevido descrito na situação problema.
    if municipio is None:
        decisao["motivo"] = "município ausente da coleta"
        return decisao
    # Registrar os números disponíveis mesmo para quem vai à conferência
    # manual: um município suspeito tem acumulado e previsão, e o revisor
    # precisa deles para decidir sem consultar outra fonte.
    for campo in ("chuva_30d_mm", "chuva_prev_7d_mm"):
        if municipio.get(campo) is not None:
            decisao[campo] = float(municipio[campo])
    if municipio["situacao"] != OK:
        decisao["motivo"] = f"município {municipio['situacao']}: {municipio['motivo']}"
        return decisao

    acumulado = float(municipio["chuva_30d_mm"])
    previsao = float(municipio["chuva_prev_7d_mm"])
    limite = apolice["limite_chuva_mm"]
    decisao["chuva_30d_mm"] = acumulado
    decisao["chuva_prev_7d_mm"] = previsao

    if acumulado < limite:
        # Calcular com Decimal para evitar resíduos de ponto flutuante em
        # valores monetários que seguem para o financeiro.
        valor = (
            Decimal(str(apolice["valor_segurado"])) * Decimal(str(apolice["fator"]))
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        decisao["decisao"] = INDENIZACAO
        decisao["valor_indenizacao"] = float(valor)
        decisao["motivo"] = f"acumulado {acumulado:.1f} mm < limite {limite:.0f} mm"
    elif acumulado <= MARGEM_ALERTA * limite and previsao < PREVISAO_ALERTA_MM:
        decisao["decisao"] = ALERTA
        decisao["motivo"] = (
            f"acumulado {acumulado:.1f} mm a até 20% do limite {limite:.0f} mm "
            f"e previsão de {previsao:.1f} mm em 7 dias"
        )
    else:
        decisao["decisao"] = SEM_ACAO
    return decisao
