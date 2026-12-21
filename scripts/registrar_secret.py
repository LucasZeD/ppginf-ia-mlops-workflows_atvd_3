"""Gravar a chave do OpenWeatherMap no Secret Block do Prefect.

A chave chega pela variável de ambiente OWM_API_KEY, que o docker compose lê
do arquivo .env do host (fora do repositório). O valor é enviado ao servidor
e armazenado no bloco; ele não é impresso nem gravado em arquivo. Sem a
variável, o bloco existente é preservado, o que permite trocar a chave
diretamente pela interface em Blocks > owm-api-key.
"""

import os
import sys

from prefect.blocks.system import Secret

from calango.config import NOME_SECRET_OWM

chave = os.environ.get("OWM_API_KEY", "").strip()
if not chave:
    print(f"    OWM_API_KEY vazia: Secret Block '{NOME_SECRET_OWM}' mantido sem alteração")
    sys.exit(0)

Secret(value=chave).save(NOME_SECRET_OWM, overwrite=True)
print(f"    Secret Block '{NOME_SECRET_OWM}' gravado ({len(chave)} caracteres, valor mascarado)")
