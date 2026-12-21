"""Flow de coleta climática da Calango Agro.

Etapas da execução:
1. Determinar a data de referência no fuso America/Sao_Paulo.
2. Ler a carteira e reduzi-la a um registro por município.
3. Disparar, via .map(), uma task por município e por fonte. O task runner
   do Prefect executa as chamadas de forma concorrente, sem threads
   escritas à mão.
4. Aguardar todas as tasks e tratar cada falha individualmente, sem
   interromper os demais municípios.
5. Comparar as temperaturas das duas fontes e marcar os suspeitos.
6. Gravar o resultado no banco de auditoria, inclusive as falhas.
7. Encerrar com falha se mais de 20% dos municípios falharem. Nesse caso o
   flow termina em Failed e a Automation da indenização não é acionada.
"""

from datetime import date
from pathlib import Path

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.concurrency.sync import rate_limit
from prefect.futures import wait
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner

from calango import armazenamento
from calango.carteira import ler_carteira, municipios_unicos
from calango.clima import (
    ErroPermanente,
    consultar_open_meteo,
    consultar_openweathermap,
)
from calango.config import (
    CAMINHO_CARTEIRA,
    ESPERA_MAXIMA_VAGA_S,
    FUSO,
    LIMITE_FALHAS,
    LIMITE_TAXA_OPEN_METEO,
    LIMITE_TAXA_OWM,
    NOME_SECRET_OWM,
)
from calango.regras import FALHA, SUSPEITO, avaliar_municipio


class ColetaComFalhaGeneralizada(Exception):
    """Sinaliza que a proporção de municípios com falha excedeu o limite."""


def repetir_se_transitorio(task, task_run, state) -> bool:
    """Decidir se a task deve receber nova tentativa.

    O Prefect chama esta função a cada falha e entrega a exceção em
    state.data. Erros permanentes, como chave inválida (HTTP 401), não são
    repetidos: a repetição apenas atrasaria em vários minutos o momento em
    que a coleta reconhece a falha generalizada.
    """
    return not isinstance(state.data, ErroPermanente)


def aguardar_vaga(limite: str) -> None:
    """Bloquear a task até haver vaga no limite global de taxa da API.

    A chamada fica dentro da task, e não no flow, para que também as novas
    tentativas passem pela trava: sem isso, uma instabilidade da API faria
    todas as tasks repetirem a chamada em rajada. Com strict=True, a ausência
    do limite no servidor gera erro em vez de liberar chamadas sem controle.
    """
    rate_limit(limite, occupy=1, timeout_seconds=ESPERA_MAXIMA_VAGA_S, strict=True)


# Configuração comum às tasks de captura. As esperas crescentes, com jitter,
# evitam que todas as tasks repitam a chamada no mesmo instante após uma
# instabilidade da API. NO_CACHE garante dado novo em cada execução.
OPCOES_CAPTURA = dict(
    retries=3,
    retry_delay_seconds=[5, 15, 30],
    retry_jitter_factor=0.5,
    retry_condition_fn=repetir_se_transitorio,
    cache_policy=NO_CACHE,
)


@task(name="capturar-open-meteo", task_run_name="open-meteo-{municipio[nome]}", **OPCOES_CAPTURA)
def capturar_open_meteo(municipio: dict) -> dict:
    """Capturar chuva acumulada, previsão e temperatura atual no Open-Meteo."""
    aguardar_vaga(LIMITE_TAXA_OPEN_METEO)
    return consultar_open_meteo(municipio)


@task(
    name="capturar-openweathermap",
    task_run_name="openweathermap-{municipio[nome]}",
    **OPCOES_CAPTURA,
)
def capturar_openweathermap(municipio: dict) -> dict:
    """Capturar a temperatura atual no OpenWeatherMap.

    A chave é lida do Secret Block dentro da própria task. Assim, ela não
    aparece como parâmetro de task nem trafega entre componentes do Prefect,
    e sua troca no servidor vale para a próxima execução sem novo deploy.
    """
    chave = Secret.load(NOME_SECRET_OWM).get()
    aguardar_vaga(LIMITE_TAXA_OWM)
    return consultar_openweathermap(municipio, chave)


@task(name="registrar-inicio-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def registrar_inicio(id_execucao: str, data_ref: date, caminho: str, total: int) -> None:
    armazenamento.registrar_inicio_coleta(id_execucao, data_ref, caminho, total)


@task(name="gravar-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def gravar_coleta(id_execucao: str, data_ref: date, registros: list[dict]) -> None:
    armazenamento.gravar_municipios(id_execucao, data_ref, registros)


@task(name="finalizar-coleta", retries=2, retry_delay_seconds=5, cache_policy=NO_CACHE)
def finalizar(id_execucao: str, status: str, falhas: int, suspeitos: int) -> None:
    armazenamento.finalizar_coleta(id_execucao, status, falhas, suspeitos)


def data_referencia() -> date:
    """Converter o horário agendado da execução para a data local.

    Usar o horário agendado, e não o relógio do worker, mantém a mesma data
    mesmo que a execução fique na fila e só comece após a meia-noite.
    """
    return flow_run.scheduled_start_time.astimezone(FUSO).date()


def obter_resultado(futuro) -> tuple[dict | None, str | None]:
    """Extrair o resultado de uma task sem propagar a exceção ao flow.

    Com raise_on_failure=False, o futuro devolve a exceção em vez de
    lançá-la. É esse tratamento que impede que a falha de um município
    interrompa a coleta inteira, como ocorria no script original.
    """
    if futuro.state.is_completed():
        return futuro.result(), None
    erro = futuro.result(raise_on_failure=False)
    return None, str(erro) if isinstance(erro, Exception) else futuro.state.message


@flow(
    name="coleta-climatica",
    description="Coleta diária de chuva e temperatura para a carteira da Calango Agro.",
    # Até 16 chamadas simultâneas. O valor atende 400 municípios em poucos
    # minutos e respeita a cota gratuita do OpenWeatherMap (60 chamadas/min)
    # quando somado ao tempo de resposta da API.
    task_runner=ThreadPoolTaskRunner(max_workers=16),
)
def coleta_climatica(caminho_carteira: str | None = None) -> dict:
    logger = get_run_logger()

    # Etapa 1: data de referência e identificador da execução. O id do flow
    # run é a chave que liga os dados gravados à execução vista na interface.
    data_ref = data_referencia()
    id_execucao = str(flow_run.id)
    caminho = Path(caminho_carteira) if caminho_carteira else CAMINHO_CARTEIRA

    # Etapa 2: carteira e deduplicação por município.
    apolices = ler_carteira(caminho)
    municipios = municipios_unicos(apolices)
    logger.info(
        "Data de referência %s: %d apólices em %d municípios",
        data_ref, len(apolices), len(municipios),
    )
    registrar_inicio(id_execucao, data_ref, str(caminho), len(municipios))

    # Etapa 3: captura paralela. Cada .map() cria uma task por município e as
    # duas fontes são submetidas antes de qualquer espera, de modo que todas
    # as chamadas competem pelo mesmo pool de execução.
    futuros_om = capturar_open_meteo.map(municipios)
    futuros_owm = capturar_openweathermap.map(municipios)

    # Etapa 4: aguardar todas as tasks antes de consolidar.
    wait(list(futuros_om) + list(futuros_owm))

    # Etapa 5: consolidar cada município e classificar a situação.
    registros = []
    for municipio, f_om, f_owm in zip(municipios, futuros_om, futuros_owm):
        dados_om, erro_om = obter_resultado(f_om)
        dados_owm, erro_owm = obter_resultado(f_owm)
        erros = [e for e in (erro_om, erro_owm) if e]
        registros.append(avaliar_municipio(municipio, dados_om, dados_owm, erros))

    falhas = [r for r in registros if r["situacao"] == FALHA]
    suspeitos = [r for r in registros if r["situacao"] == SUSPEITO]

    # Etapa 6: gravar antes de decidir o status, para que também a coleta
    # que falhou deixe registro do que foi consultado.
    gravar_coleta(id_execucao, data_ref, registros)

    for r in suspeitos:
        logger.warning("Município SUSPEITO %s/%s: %s", r["municipio"], r["uf"], r["motivo"])
    for r in falhas:
        logger.error("Município com FALHA %s/%s: %s", r["municipio"], r["uf"], r["motivo"])

    create_table_artifact(
        key=f"coleta-{data_ref.isoformat()}",
        table=[
            {
                "municipio": r["municipio"],
                "situacao": r["situacao"],
                "chuva_30d_mm": r["chuva_30d_mm"],
                "chuva_prev_7d_mm": r["chuva_prev_7d_mm"],
                "temp_open_meteo_c": r["temp_open_meteo_c"],
                "temp_openweathermap_c": r["temp_openweathermap_c"],
                "motivo": r["motivo"],
            }
            for r in registros
        ],
        description=f"Dados climáticos por município em {data_ref.isoformat()}",
    )

    # Etapa 7: regra de corte. Até 20% de falhas, o problema é tratado como
    # pontual e as apólices afetadas vão para conferência manual. Acima
    # disso, a causa provável é comum a todos (API fora do ar, chave
    # inválida) e a coleta inteira é marcada como falha.
    taxa = len(falhas) / len(registros)
    logger.info(
        "Resumo: %d ok, %d suspeitos, %d com falha (%.0f%% de falhas, limite %.0f%%)",
        len(registros) - len(falhas) - len(suspeitos), len(suspeitos), len(falhas),
        taxa * 100, LIMITE_FALHAS * 100,
    )
    if taxa > LIMITE_FALHAS:
        finalizar(id_execucao, "falha", len(falhas), len(suspeitos))
        raise ColetaComFalhaGeneralizada(
            f"{len(falhas)} de {len(registros)} municípios falharam "
            f"({taxa:.0%} > {LIMITE_FALHAS:.0%}); indenização não será disparada"
        )

    finalizar(id_execucao, "sucesso", len(falhas), len(suspeitos))
    return {
        "data_referencia": data_ref.isoformat(),
        "municipios": len(registros),
        "falhas": len(falhas),
        "suspeitos": len(suspeitos),
    }
