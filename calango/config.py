"""Parâmetros de negócio e de infraestrutura compartilhados pelos dois flows.

Concentrar os limiares em um único módulo evita que a coleta e a indenização
usem valores diferentes para a mesma regra e facilita a revisão pela área de
produto sem leitura do restante do código.
"""

import os
from pathlib import Path
from zoneinfo import ZoneInfo

# Ancorar as datas no fuso de Minas Gerais. A apólice é contratada sobre o dia
# civil do produtor, e o servidor opera em UTC; sem a conversão, a coleta das
# 06:00 seria registrada com a data correta, mas uma execução manual após as
# 21:00 seria atribuída ao dia seguinte.
FUSO = ZoneInfo("America/Sao_Paulo")

# Janela climática exigida pelo enunciado: 30 dias anteriores a hoje para o
# acumulado e hoje mais os 6 dias seguintes (7 no total) para a previsão.
DIAS_HISTORICO = 30
DIAS_PREVISAO = 7

# Regras de qualidade e de decisão.
LIMIAR_DIVERGENCIA_C = 3.0  # diferença máxima aceita entre as duas fontes
LIMITE_FALHAS = 0.20  # acima desta fração a coleta inteira falha
MARGEM_ALERTA = 1.20  # alerta quando limite <= acumulado <= 1,2 x limite
PREVISAO_ALERTA_MM = 5.0  # alerta apenas se a previsão de 7 dias for menor

# Nome do Secret Block que guarda a chave do OpenWeatherMap. O código conhece
# apenas o nome do bloco; o valor é lido do servidor Prefect em tempo de
# execução e nunca é gravado em arquivo.
NOME_SECRET_OWM = "owm-api-key"

# Limites globais de taxa (Global Concurrency Limits do Prefect com decaimento
# de vagas). Ficam no servidor e valem para todos os workers somados, de modo
# que acrescentar réplicas não multiplica o volume de chamadas às APIs. Cada
# requisição ocupa uma vaga, e as vagas se recompõem à taxa configurada no
# deploy (scripts/deploy.sh):
# - OpenWeatherMap: 0,8 chamada/s (48/min), abaixo da cota gratuita de 60/min;
# - Open-Meteo: 2 chamadas/s (120/min), abaixo do limite gratuito de 600/min.
# A rajada máxima é de 5 chamadas por API, o que evita picos que a API
# poderia interpretar como abuso.
LIMITE_TAXA_OPEN_METEO = "taxa-open-meteo"
LIMITE_TAXA_OWM = "taxa-openweathermap"
# Espera máxima por uma vaga. Com 400 municípios a 0,8/s, a última chamada do
# OpenWeatherMap sai em cerca de 8,5 minutos; 15 minutos deixam folga para
# novas tentativas sem prender a task indefinidamente.
ESPERA_MAXIMA_VAGA_S = 900

# Tempo máximo de espera por resposta HTTP. Sem limite, uma API lenta
# prenderia a thread da task indefinidamente e atrasaria a coleta inteira.
TIMEOUT_HTTP_S = 20

# Caminhos e conexões recebidos por variável de ambiente. Os valores padrão
# correspondem à imagem Docker, na qual o código fica em /opt/prefect/calango.
RAIZ_PROJETO = Path(os.getenv("CALANGO_RAIZ", "/opt/prefect/calango"))
CAMINHO_CARTEIRA = Path(
    os.getenv("CALANGO_CARTEIRA", str(RAIZ_PROJETO / "dados" / "carteira.csv"))
)
URL_BANCO = os.getenv(
    "CALANGO_DB_URL", "postgresql://calango:calango@localhost:5432/calango"
)
