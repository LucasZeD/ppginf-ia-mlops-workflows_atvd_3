"""Testes das regras de negócio, executáveis sem infraestrutura.

    docker compose run --rm cli python -m pytest -q tests
"""

from calango.regras import (
    ALERTA,
    CONFERENCIA,
    FALHA,
    INDENIZACAO,
    OK,
    SEM_ACAO,
    SUSPEITO,
    avaliar_municipio,
    decidir_apolice,
)

MUNICIPIO = {"nome": "Uberaba", "uf": "MG", "latitude": -19.7, "longitude": -47.9}
APOLICE = {
    "apolice": "AGR-X", "municipio": "Uberaba", "uf": "MG", "cultura": "soja",
    "limite_chuva_mm": 150.0, "valor_segurado": 100000.0, "fator": 0.4,
}


def om(temp=25.0, chuva=100.0, previsao=0.0):
    return {"temperatura_c": temp, "chuva_30d_mm": chuva, "chuva_prev_7d_mm": previsao}


def owm(temp=25.0):
    return {"temperatura_c": temp}


def situacao(chuva, previsao=0.0):
    return {"situacao": OK, "motivo": None, "chuva_30d_mm": chuva, "chuva_prev_7d_mm": previsao}


def test_divergencia_acima_de_3_graus_marca_suspeito():
    assert avaliar_municipio(MUNICIPIO, om(25.0), owm(28.1), [])["situacao"] == SUSPEITO


def test_divergencia_de_exatamente_3_graus_nao_e_suspeita():
    assert avaliar_municipio(MUNICIPIO, om(25.0), owm(28.0), [])["situacao"] == OK


def test_fonte_ausente_marca_falha():
    registro = avaliar_municipio(MUNICIPIO, om(), None, ["OpenWeatherMap: HTTP 401"])
    assert registro["situacao"] == FALHA
    assert "401" in registro["motivo"]


def test_acumulado_abaixo_do_limite_indeniza():
    d = decidir_apolice(APOLICE, situacao(149.9))
    assert d["decisao"] == INDENIZACAO
    assert d["valor_indenizacao"] == 40000.0


def test_acumulado_igual_ao_limite_nao_indeniza():
    assert decidir_apolice(APOLICE, situacao(150.0, 1.0))["decisao"] == ALERTA


def test_alerta_respeita_margem_de_20_por_cento():
    assert decidir_apolice(APOLICE, situacao(180.0, 4.9))["decisao"] == ALERTA
    assert decidir_apolice(APOLICE, situacao(180.1, 0.0))["decisao"] == SEM_ACAO


def test_alerta_exige_previsao_menor_que_5_mm():
    assert decidir_apolice(APOLICE, situacao(160.0, 5.0))["decisao"] == SEM_ACAO


def test_municipio_suspeito_vai_para_conferencia_sem_valor():
    municipio = {"situacao": SUSPEITO, "motivo": "divergência", "chuva_30d_mm": 0.0, "chuva_prev_7d_mm": 0.0}
    d = decidir_apolice(APOLICE, municipio)
    assert d["decisao"] == CONFERENCIA
    assert d["valor_indenizacao"] == 0.0


def test_conferencia_preserva_acumulado_para_o_revisor():
    municipio = {"situacao": SUSPEITO, "motivo": "divergência", "chuva_30d_mm": 90.0, "chuva_prev_7d_mm": 2.0}
    d = decidir_apolice(APOLICE, municipio)
    assert d["decisao"] == CONFERENCIA
    assert d["chuva_30d_mm"] == 90.0
