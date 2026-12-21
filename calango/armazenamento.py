"""Persistência dos resultados diários no PostgreSQL para auditoria.

O banco "calango" fica no mesmo serviço Postgres do servidor Prefect, mas em
base separada, e é acessado pela rede. Assim, a coleta e a indenização podem
rodar em containers ou máquinas diferentes e ainda ler o mesmo resultado, o
que não aconteceria com arquivos no disco local de um worker.

Três tabelas guardam o histórico, todas com a data de referência:
- coleta_execucao: uma linha por execução da coleta, com o status final;
- coleta_municipio: o dado climático usado para cada município, incluindo
  as respostas das APIs em JSONB, que servem de prova em uma contestação;
- decisao_apolice: a decisão sobre cada apólice e os números que a sustentam.
"""

from datetime import date

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from calango.config import URL_BANCO

ESQUEMA = """
CREATE TABLE IF NOT EXISTS coleta_execucao (
    id_execucao        uuid PRIMARY KEY,
    data_referencia    date        NOT NULL,
    caminho_carteira   text        NOT NULL,
    status             text        NOT NULL,
    total_municipios   integer     NOT NULL,
    municipios_falha   integer,
    municipios_suspeitos integer,
    iniciada_em        timestamptz NOT NULL DEFAULT now(),
    finalizada_em      timestamptz
);
CREATE INDEX IF NOT EXISTS ix_coleta_execucao_data
    ON coleta_execucao (data_referencia);

CREATE TABLE IF NOT EXISTS coleta_municipio (
    id_execucao        uuid    NOT NULL REFERENCES coleta_execucao,
    data_referencia    date    NOT NULL,
    municipio          text    NOT NULL,
    uf                 text    NOT NULL,
    latitude           numeric NOT NULL,
    longitude          numeric NOT NULL,
    situacao           text    NOT NULL,
    motivo             text,
    chuva_30d_mm       numeric,
    chuva_prev_7d_mm   numeric,
    temp_open_meteo_c  numeric,
    temp_openweathermap_c numeric,
    divergencia_c      numeric,
    dados_brutos       jsonb   NOT NULL,
    gravado_em         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id_execucao, municipio, uf)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    id_execucao_indenizacao uuid NOT NULL,
    id_execucao_coleta uuid    NOT NULL REFERENCES coleta_execucao,
    data_referencia    date    NOT NULL,
    apolice            text    NOT NULL,
    municipio          text    NOT NULL,
    cultura            text    NOT NULL,
    limite_chuva_mm    numeric NOT NULL,
    valor_segurado     numeric NOT NULL,
    fator              numeric NOT NULL,
    chuva_30d_mm       numeric,
    chuva_prev_7d_mm   numeric,
    decisao            text    NOT NULL,
    valor_indenizacao  numeric NOT NULL,
    motivo             text,
    decidido_em        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id_execucao_indenizacao, apolice)
);
CREATE INDEX IF NOT EXISTS ix_decisao_apolice_data
    ON decisao_apolice (data_referencia);
"""


def conectar() -> psycopg.Connection:
    """Abrir conexão com o banco de auditoria e garantir o esquema.

    O CREATE IF NOT EXISTS torna a operação idempotente e dispensa um passo
    manual de migração ao subir o ambiente pela primeira vez.
    """
    conexao = psycopg.connect(URL_BANCO, autocommit=False)
    with conexao.cursor() as cursor:
        cursor.execute(ESQUEMA)
    conexao.commit()
    return conexao


def registrar_inicio_coleta(
    id_execucao: str, data_ref: date, caminho_carteira: str, total: int
) -> None:
    """Criar o registro da execução com status em_andamento.

    O ON CONFLICT permite que uma nova tentativa da mesma execução reutilize
    a linha em vez de falhar por chave duplicada.
    """
    with conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO coleta_execucao
                (id_execucao, data_referencia, caminho_carteira, status, total_municipios)
            VALUES (%s, %s, %s, 'em_andamento', %s)
            ON CONFLICT (id_execucao) DO UPDATE
               SET status = 'em_andamento', finalizada_em = NULL
            """,
            (id_execucao, data_ref, caminho_carteira, total),
        )


def gravar_municipios(id_execucao: str, data_ref: date, registros: list[dict]) -> None:
    """Gravar o resultado de cada município, inclusive os que falharam."""
    with conectar() as conexao, conexao.cursor() as cursor:
        for r in registros:
            cursor.execute(
                """
                INSERT INTO coleta_municipio
                    (id_execucao, data_referencia, municipio, uf, latitude, longitude,
                     situacao, motivo, chuva_30d_mm, chuva_prev_7d_mm,
                     temp_open_meteo_c, temp_openweathermap_c, divergencia_c, dados_brutos)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id_execucao, municipio, uf) DO UPDATE SET
                    situacao = EXCLUDED.situacao, motivo = EXCLUDED.motivo,
                    chuva_30d_mm = EXCLUDED.chuva_30d_mm,
                    chuva_prev_7d_mm = EXCLUDED.chuva_prev_7d_mm,
                    temp_open_meteo_c = EXCLUDED.temp_open_meteo_c,
                    temp_openweathermap_c = EXCLUDED.temp_openweathermap_c,
                    divergencia_c = EXCLUDED.divergencia_c,
                    dados_brutos = EXCLUDED.dados_brutos, gravado_em = now()
                """,
                (
                    id_execucao, data_ref, r["municipio"], r["uf"], r["latitude"],
                    r["longitude"], r["situacao"], r["motivo"], r["chuva_30d_mm"],
                    r["chuva_prev_7d_mm"], r["temp_open_meteo_c"],
                    r["temp_openweathermap_c"], r["divergencia_c"],
                    Jsonb(r["dados_brutos"]),
                ),
            )


def finalizar_coleta(id_execucao: str, status: str, falhas: int, suspeitos: int) -> None:
    """Registrar o status final da coleta (sucesso ou falha)."""
    with conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(
            """
            UPDATE coleta_execucao
               SET status = %s, municipios_falha = %s, municipios_suspeitos = %s,
                   finalizada_em = now()
             WHERE id_execucao = %s
            """,
            (status, falhas, suspeitos, id_execucao),
        )


def localizar_coleta(id_execucao: str | None, data_ref: date | None) -> dict | None:
    """Encontrar a coleta a indenizar pelo identificador ou pela data.

    Pelo identificador, a indenização usa exatamente a execução que a
    disparou. Pela data, usada em reprocessamento manual, escolhe a coleta
    bem-sucedida mais recente daquele dia.
    """
    with conectar() as conexao, conexao.cursor(row_factory=dict_row) as cursor:
        if id_execucao:
            cursor.execute(
                "SELECT * FROM coleta_execucao WHERE id_execucao = %s", (id_execucao,)
            )
        else:
            cursor.execute(
                """
                SELECT * FROM coleta_execucao
                 WHERE data_referencia = %s AND status = 'sucesso'
                 ORDER BY finalizada_em DESC LIMIT 1
                """,
                (data_ref,),
            )
        return cursor.fetchone()


def ler_municipios(id_execucao: str) -> list[dict]:
    """Ler os dados por município de uma coleta."""
    with conectar() as conexao, conexao.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """
            SELECT municipio, uf, situacao, motivo, chuva_30d_mm, chuva_prev_7d_mm,
                   temp_open_meteo_c, temp_openweathermap_c, divergencia_c
              FROM coleta_municipio WHERE id_execucao = %s
            """,
            (id_execucao,),
        )
        return cursor.fetchall()


def gravar_decisoes(
    id_indenizacao: str, id_coleta: str, data_ref: date, decisoes: list[dict]
) -> None:
    """Gravar a decisão de cada apólice com os números que a justificam."""
    with conectar() as conexao, conexao.cursor() as cursor:
        for d in decisoes:
            cursor.execute(
                """
                INSERT INTO decisao_apolice
                    (id_execucao_indenizacao, id_execucao_coleta, data_referencia,
                     apolice, municipio, cultura, limite_chuva_mm, valor_segurado, fator,
                     chuva_30d_mm, chuva_prev_7d_mm, decisao, valor_indenizacao, motivo)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id_execucao_indenizacao, apolice) DO UPDATE SET
                    decisao = EXCLUDED.decisao,
                    valor_indenizacao = EXCLUDED.valor_indenizacao,
                    motivo = EXCLUDED.motivo, decidido_em = now()
                """,
                (
                    id_indenizacao, id_coleta, data_ref, d["apolice"], d["municipio"],
                    d["cultura"], d["limite_chuva_mm"], d["valor_segurado"], d["fator"],
                    d["chuva_30d_mm"], d["chuva_prev_7d_mm"], d["decisao"],
                    d["valor_indenizacao"], d["motivo"],
                ),
            )
