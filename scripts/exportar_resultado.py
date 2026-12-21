"""Exportar o resultado gravado de um dia para a pasta output.

Uso, a partir do host:
    docker compose run --rm cli python scripts/exportar_resultado.py [AAAA-MM-DD]

A fonte oficial do resultado continua sendo o banco de auditoria. A
exportação gera uma cópia legível, organizada por data, para anexar a uma
resposta de contestação ou ao relatório:
    output/<data>/coletas.csv            execuções da coleta no dia
    output/<data>/coleta_municipios.csv  dado climático por município
    output/<data>/decisoes_apolices.csv  decisão por apólice
    output/<data>/dados_brutos.json      respostas das APIs por município
"""

import csv
import json
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from psycopg.rows import dict_row

from calango.armazenamento import conectar
from calango.config import FUSO, RAIZ_PROJETO


def converter(valor):
    """Converter tipos do banco para texto ou número serializável."""
    if isinstance(valor, Decimal):
        return float(valor)
    if isinstance(valor, (date, datetime)):
        return valor.isoformat()
    return valor


def gravar_csv(caminho: Path, linhas: list[dict]) -> None:
    if not linhas:
        caminho.write_text("", encoding="utf-8")
        return
    with open(caminho, "w", encoding="utf-8", newline="") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=list(linhas[0].keys()))
        escritor.writeheader()
        escritor.writerows({k: converter(v) for k, v in linha.items()} for linha in linhas)


def main() -> None:
    data_ref = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else datetime.now(FUSO).date()
    destino = RAIZ_PROJETO / "output" / data_ref.isoformat()
    destino.mkdir(parents=True, exist_ok=True)

    with conectar() as conexao, conexao.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "SELECT * FROM coleta_execucao WHERE data_referencia = %s ORDER BY iniciada_em",
            (data_ref,),
        )
        coletas = cursor.fetchall()
        cursor.execute(
            """
            SELECT id_execucao, municipio, uf, situacao, motivo, chuva_30d_mm,
                   chuva_prev_7d_mm, temp_open_meteo_c, temp_openweathermap_c,
                   divergencia_c, gravado_em
              FROM coleta_municipio WHERE data_referencia = %s
             ORDER BY gravado_em, municipio
            """,
            (data_ref,),
        )
        municipios = cursor.fetchall()
        cursor.execute(
            "SELECT id_execucao, municipio, dados_brutos FROM coleta_municipio "
            "WHERE data_referencia = %s ORDER BY gravado_em, municipio",
            (data_ref,),
        )
        brutos = cursor.fetchall()
        cursor.execute(
            "SELECT * FROM decisao_apolice WHERE data_referencia = %s ORDER BY decidido_em, apolice",
            (data_ref,),
        )
        decisoes = cursor.fetchall()

    gravar_csv(destino / "coletas.csv", coletas)
    gravar_csv(destino / "coleta_municipios.csv", municipios)
    gravar_csv(destino / "decisoes_apolices.csv", decisoes)
    (destino / "dados_brutos.json").write_text(
        json.dumps(
            [{k: converter(v) if k != "dados_brutos" else v for k, v in b.items()} for b in brutos],
            ensure_ascii=False, indent=2, default=str,
        ),
        encoding="utf-8",
    )
    print(
        f"{data_ref}: {len(coletas)} coletas, {len(municipios)} registros de município, "
        f"{len(decisoes)} decisões exportadas para output/{data_ref.isoformat()}"
    )


if __name__ == "__main__":
    main()
