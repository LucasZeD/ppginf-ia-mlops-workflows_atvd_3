#!/usr/bin/env bash
# Script de deploy, executado dentro do container "cli":
#   docker compose run --rm cli bash scripts/deploy.sh
#
# Etapas:
# 1. Criar o work pool do tipo process, consumido pelos workers.
# 2. Criar os limites globais de taxa das APIs (trava contra sobrecarga).
# 3. Registrar a chave do OpenWeatherMap como Secret Block.
# 4. Registrar os deployments, o agendamento e a Automation do prefect.yaml.
set -euo pipefail

cd /opt/prefect/calango
POOL="calango-agro"

echo "1/4 Work pool ${POOL}"
# O inspect falha quando o pool não existe; nesse caso, criá-lo. Os workers
# também criariam o pool ao iniciar, mas criá-lo aqui torna o deploy
# independente da ordem de subida dos serviços.
if prefect work-pool inspect "${POOL}" >/dev/null 2>&1; then
  echo "    já existe"
else
  prefect work-pool create "${POOL}" --type process
fi

echo "2/4 Limites globais de taxa das APIs"
# Criar ou atualizar os limites usados por rate_limit() nas tasks de captura.
# --limit é a rajada máxima e --slot-decay-per-second é a taxa sustentada
# (vagas devolvidas por segundo). Os nomes coincidem com calango/config.py.
definir_limite() {
  local nome="$1" rajada="$2" taxa="$3"
  if prefect gcl inspect "${nome}" >/dev/null 2>&1; then
    prefect gcl update "${nome}" --limit "${rajada}" --slot-decay-per-second "${taxa}" >/dev/null
  else
    prefect gcl create "${nome}" --limit "${rajada}" --slot-decay-per-second "${taxa}" >/dev/null
  fi
  echo "    ${nome}: rajada ${rajada}, ${taxa} chamada(s)/s"
}
definir_limite taxa-openweathermap 5 0.8
definir_limite taxa-open-meteo 5 2

echo "3/4 Secret Block"
python scripts/registrar_secret.py

echo "4/4 Deployments e Automation"
# --no-prompt evita perguntas interativas, que travariam a execução sem TTY.
prefect --no-prompt deploy --all

prefect deployment ls
prefect automation ls
