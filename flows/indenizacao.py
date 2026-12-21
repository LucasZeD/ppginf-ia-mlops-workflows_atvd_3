"""Flow de indenização da Calango Agro.

O flow não tem agendamento próprio. Ele é executado pela Automation criada
no deploy, que observa o evento prefect.flow-run.Completed da coleta e passa
apenas o identificador da execução que terminou. Os dados climáticos não
trafegam entre os flows: a indenização os lê do banco de auditoria, o que
mantém a comunicação dentro do limite das Variables e dos parâmetros e
permite que cada flow rode em um worker diferente.

Etapas da execução:
1. Localizar a coleta pelo identificador recebido (ou pela data, em
   reprocessamento manual) e confirmar que ela terminou com sucesso.
2. Ler os dados por município dessa coleta e a carteira usada por ela.
3. Decidir cada apólice: conferência manual, indenização, alerta ou nada.
4. Gravar as decisões com os números que as sustentam.
5. Registrar no log e em um artefato as indenizações, os alertas e a
   lista de conferência manual.
"""

from collections import Counter
from datetime import date, datetime
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact
from prefect.cache_policies import NO_CACHE
from prefect.runtime import flow_run

from calango import armazenamento
from calango.carteira import ler_carteira
from calango.config import FUSO
from calango.regras import ALERTA, CONFERENCIA, INDENIZACAO, decidir_apolice

PREFIXO_RECURSO = "prefect.flow-run."


def formatar_reais(valor: float) -> str:
    """Formatar valor monetário no padrão brasileiro para o log."""
    texto = f"{valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"R$ {texto}"


@task(name="localizar-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def localizar_coleta(id_coleta: str | None, data_ref: date) -> dict:
    """Obter a coleta e impedir indenização sobre coleta sem sucesso.

    A Automation já dispara somente após uma coleta Completed. A conferência
    do status gravado protege também as execuções manuais, que poderiam
    apontar para uma coleta com falha ou ainda em andamento.
    """
    coleta = armazenamento.localizar_coleta(id_coleta, data_ref)
    if coleta is None:
        alvo = id_coleta or f"data {data_ref}"
        raise ValueError(f"Nenhuma coleta bem-sucedida encontrada para {alvo}")
    if coleta["status"] != "sucesso":
        raise ValueError(
            f"Coleta {coleta['id_execucao']} com status {coleta['status']}; "
            "a indenização exige coleta com sucesso"
        )
    return coleta


@task(name="ler-dados-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def ler_dados_coleta(id_coleta: str) -> list[dict]:
    return armazenamento.ler_municipios(id_coleta)


@task(name="decidir-apolices", cache_policy=NO_CACHE)
def decidir_apolices(apolices: list[dict], municipios: list[dict]) -> list[dict]:
    """Aplicar as regras a cada apólice usando o dado do seu município."""
    por_municipio = {(m["municipio"], m["uf"]): m for m in municipios}
    return [
        decidir_apolice(a, por_municipio.get((a["municipio"], a["uf"])))
        for a in apolices
    ]


@task(name="gravar-decisoes", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def gravar_decisoes(id_indenizacao: str, id_coleta: str, data_ref: date, decisoes: list[dict]) -> None:
    armazenamento.gravar_decisoes(id_indenizacao, id_coleta, data_ref, decisoes)


@flow(
    name="indenizacao",
    description="Cálculo de indenizações, alertas e conferência manual a partir de uma coleta.",
)
def indenizacao(id_coleta: str | None = None, data_referencia: str | None = None) -> dict:
    logger = get_run_logger()

    # Etapa 1: o evento entrega o recurso no formato prefect.flow-run.<uuid>;
    # remover o prefixo deixa apenas o identificador gravado pela coleta.
    if id_coleta and id_coleta.startswith(PREFIXO_RECURSO):
        id_coleta = id_coleta[len(PREFIXO_RECURSO):]
    data_ref = (
        date.fromisoformat(data_referencia)
        if data_referencia
        else datetime.now(FUSO).date()
    )
    coleta = localizar_coleta(id_coleta, data_ref)
    id_coleta = str(coleta["id_execucao"])
    data_ref = coleta["data_referencia"]
    logger.info("Indenizando a coleta %s de %s", id_coleta, data_ref)

    # Etapa 2: dados climáticos gravados e a mesma carteira usada na coleta.
    municipios = ler_dados_coleta(id_coleta)
    apolices = ler_carteira(Path(coleta["caminho_carteira"]))

    # Etapa 3: decisão por apólice.
    decisoes = decidir_apolices(apolices, municipios)

    # Etapa 4: gravação para auditoria, vinculada às duas execuções.
    gravar_decisoes(str(flow_run.id), id_coleta, data_ref, decisoes)

    # Etapa 5: publicação no log, que é o que o financeiro e a auditoria
    # consultam na interface do Prefect.
    indenizacoes = [d for d in decisoes if d["decisao"] == INDENIZACAO]
    alertas = [d for d in decisoes if d["decisao"] == ALERTA]
    conferencia = [d for d in decisoes if d["decisao"] == CONFERENCIA]

    for d in indenizacoes:
        logger.info(
            "INDENIZAÇÃO %s %s (%s): %s -> %s",
            d["apolice"], d["municipio"], d["cultura"], d["motivo"],
            formatar_reais(d["valor_indenizacao"]),
        )
    for d in alertas:
        logger.warning("ALERTA %s %s (%s): %s", d["apolice"], d["municipio"], d["cultura"], d["motivo"])
    for d in conferencia:
        logger.warning("CONFERÊNCIA MANUAL %s %s: %s", d["apolice"], d["municipio"], d["motivo"])

    total = sum(d["valor_indenizacao"] for d in indenizacoes)
    contagem = Counter(d["decisao"] for d in decisoes)
    logger.info(
        "Resumo de %s: %d indenizações (%s), %d alertas, %d em conferência manual, %d sem ação",
        data_ref, len(indenizacoes), formatar_reais(total), len(alertas),
        len(conferencia), contagem.get("sem_acao", 0),
    )

    create_table_artifact(
        key=f"indenizacao-{data_ref.isoformat()}",
        table=[
            {k: d[k] for k in ("apolice", "municipio", "cultura", "limite_chuva_mm",
                               "chuva_30d_mm", "chuva_prev_7d_mm", "decisao",
                               "valor_indenizacao", "motivo")}
            for d in decisoes
        ],
        description=f"Decisão por apólice em {data_ref.isoformat()} (coleta {id_coleta})",
    )

    return {
        "data_referencia": data_ref.isoformat(),
        "id_coleta": id_coleta,
        "indenizacoes": len(indenizacoes),
        "valor_total": total,
        "alertas": len(alertas),
        "conferencia_manual": len(conferencia),
    }
