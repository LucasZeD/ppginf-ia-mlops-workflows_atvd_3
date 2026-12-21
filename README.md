# Atividade 03 Prefect: monitoramento climático da Calango Agro

Autor: Lucas Zegrine Duarte (lucas.zegrine@gmail.com)
Pós-graduação em Engenharia de Inteligência Artificial e MLOps, PUC Minas.

O projeto substitui o script de notebook do seguro paramétrico por dois pipelines no Prefect 3.7.6. A **coleta** consulta Open-Meteo e OpenWeatherMap para cada município da carteira, confere uma fonte com a outra e grava o resultado. A **indenização** é disparada por uma Automation quando a coleta termina com sucesso. Ela calcula indenizações, alertas e a lista de conferência manual.

O relatório com as capturas de execução está em [evidencias.pdf](evidencias.pdf). O fonte LaTeX está em [relatorio/](relatorio/).

## 1. Como subir o ambiente e executar

Requisitos: Docker Desktop em modo Linux, com Docker Compose V2, e uma chave da API Current Weather do OpenWeatherMap.

```powershell
# 1. Informar a chave fora do repositório (o .env está no .gitignore)
Copy-Item .env.example .env
notepad .env                      # preencher OWM_API_KEY=

# 2. Construir a imagem dos workers e subir Postgres, servidor e 2 workers
docker compose up -d --build
docker compose ps

# 3. Criar o work pool, os limites de taxa, o Secret Block, os deployments, o agendamento e a Automation
docker compose run --rm cli bash scripts/deploy.sh

# 4. (Opcional) Executar os testes das regras de negócio
docker compose run --rm cli python -m pytest -q tests
```

A interface fica em <http://localhost:4200>. A coleta roda sozinha às 06:00 de Brasília. Para executar sob demanda:

```powershell
docker compose run --rm cli prefect deployment run "coleta-climatica/coleta-diaria"
```

Ao fim da coleta com sucesso, a Automation `indenizar-apos-coleta` cria a execução de `indenizacao/indenizacao-automatica`. Para reprocessar a indenização de um dia sem nova coleta, informar a data:

```powershell
docker compose run --rm cli prefect deployment run "indenizacao/indenizacao-automatica" --param data_referencia=2026-12-20
```

### Cenários de teste usados nas evidências

| Cenário | Como reproduzir | Resultado esperado |
|---|---|---|
| Falha pontual (até 20%) | `prefect deployment run "coleta-climatica/coleta-diaria" --param caminho_carteira=/opt/prefect/calango/dados/carteira_homologacao.csv` | O município `Cadastro Inválido` (latitude 95) falha com HTTP 400, a coleta termina Completed e as duas apólices `HML-*` vão para conferência manual |
| Falha generalizada | Gravar uma chave inválida em **Blocks > owm-api-key** e executar a coleta | 100% de falhas (HTTP 401), coleta Failed, nenhuma indenização criada |

A carteira de homologação é uma cópia da oficial com duas apólices adicionais. A carteira oficial ([dados/carteira.csv](dados/carteira.csv)) não foi alterada.

### Exportar o resultado de um dia

```powershell
docker compose run --rm cli python scripts/exportar_resultado.py 2026-12-20
```

Os arquivos são gravados em `output/<data>/`. Os resultados da execução usada no relatório já estão em [output/](output/).

## 2. Arquitetura

```
                    ┌────────────────────── Docker Compose ─────────────────────┐
                    │                                                           │
 navegador ──4200──▶│ prefect-server (API, UI, scheduler, automations)          │
                    │      │                                                    │
                    │      ▼                                                    │
                    │ postgres ── base "prefect"  (estado do orquestrador)      │
                    │          └─ base "calango"  (auditoria: coleta e decisão) │
                    │      ▲                                                    │
                    │      │ lê e grava                                         │
                    │ worker x2 (imagem com o código) ── work pool calango-agro │
                    └──────┼────────────────────────────────────────────────────┘
                           ▼
              Open-Meteo        OpenWeatherMap (chave no Secret Block)
```

Fluxo diário:

1. O scheduler do servidor cria a execução de `coleta-diaria` às 06:00 (`America/Sao_Paulo`).
2. Um worker do pool `calango-agro` executa o flow `coleta-climatica` em subprocesso, com o código que já está na imagem.
3. A coleta deduplica os municípios e dispara `capturar-open-meteo` e `capturar-openweathermap` com `.map()`. O `ThreadPoolTaskRunner` do Prefect executa até 16 tasks simultâneas, e cada chamada aguarda uma vaga no limite global de taxa da sua API.
4. Cada município recebe a situação `ok`, `suspeito` (diferença acima de 3 °C entre as fontes) ou `falha`. Tudo é gravado nas tabelas `coleta_execucao` e `coleta_municipio`.
5. Com até 20% de falhas, o flow termina Completed. O servidor emite `prefect.flow-run.Completed` e a Automation cria a execução de `indenizacao-automatica` com o parâmetro `id_coleta`.
6. A indenização, possivelmente em outro worker, lê os dados daquela coleta no banco, decide cada apólice, grava em `decisao_apolice` e publica o resultado no log e em um artefato.

Estrutura do repositório:

| Caminho | Conteúdo |
|---|---|
| `flows/coleta.py` | Flow de coleta, tasks de captura com retries e regra dos 20% |
| `flows/indenizacao.py` | Flow de indenização, alertas e conferência manual |
| `calango/clima.py` | Clientes HTTP sem exposição da URL nos erros |
| `calango/regras.py` | Regras de negócio puras, cobertas por `tests/` |
| `calango/armazenamento.py` | Esquema e gravação da auditoria no Postgres |
| `prefect.yaml` | Deployments, agendamento e gatilho da Automation |
| `Dockerfile`, `docker-compose.yml` | Imagem dos workers e serviços |
| `scripts/deploy.sh` | Script de deploy (work pool, Secret Block, deployments) |
| `scripts/exportar_resultado.py` | Exportação de um dia para `output/` |

## 3. Decisões para cada problema da situação problema

| Problema | Decisão | Motivo |
|---|---|---|
| **Não termina a tempo** | Captura com `.map()` sobre os municípios e `ThreadPoolTaskRunner(max_workers=16)`. Cada município é consultado uma vez, mesmo com várias apólices. | As chamadas são limitadas por rede, então a concorrência em threads gerenciadas pelo Prefect reduz o tempo total. Com 400 municípios, o tempo passa a ser definido pela trava de taxa do OpenWeatherMap (cerca de 8,5 minutos a 0,8 chamada/s), bem antes das 06:00 do dia seguinte. |
| **Sobrecarga das APIs** (complemento) | Limites globais de taxa do Prefect (`taxa-openweathermap`: rajada 5, 0,8 chamada/s; `taxa-open-meteo`: rajada 5, 2 chamadas/s), criados pelo `deploy.sh` e consumidos com `rate_limit(..., strict=True)` dentro das tasks de captura, inclusive nas novas tentativas. | Paralelizar sem controle dispararia todas as chamadas no mesmo instante, o que pode ser tratado como abuso pela API e excede a cota gratuita do OpenWeatherMap (60/min). O limite fica no servidor e vale para todos os workers somados, então mais réplicas não aumentam o volume de chamadas. A medição em `output/03-trava-taxa.txt` mostra 20 chamadas ao OpenWeatherMap distribuídas em 26 s. |
| **Um erro para tudo** | Retries com espera crescente e jitter nas tasks de captura. Os resultados são lidos com `raise_on_failure=False`. Erros permanentes (4xx) não são repetidos. Acima de 20% de municípios com falha, o flow termina Failed. | Uma falha isolada não interrompe os demais municípios e fica registrada com o motivo. Uma falha generalizada, como chave inválida ou API fora do ar, indica causa comum e não deve gerar indenização sobre dados parciais. |
| **Dados perdidos** | Agendamento no servidor (`cron 0 6 * * *`, `America/Sao_Paulo`). Execução em workers Docker com `restart: unless-stopped`, duas réplicas, num work pool. | O agendamento não depende de uma máquina pessoal ligada. Se um worker cair, o outro consome o pool. Execuções perdidas aparecem como `Late` na interface e podem ser disparadas manualmente. |
| **Pagamento indevido** | Comparação das temperaturas das duas fontes (suspeito acima de 3 °C). Série com dia sem medição tratada como falha. Apólices de municípios suspeitos ou com falha vão para conferência manual, sem indenização nem alerta. | Uma estação com defeito tende a divergir da outra fonte. Somar uma série incompleta reduziria o acumulado artificialmente. Nesses casos, a decisão passa por revisão humana. |
| **Sem prova** | Banco `calango` com `coleta_execucao`, `coleta_municipio` (incluindo as respostas das APIs em JSONB) e `decisao_apolice`, todos com a data de referência e o id do flow run. Artefatos de tabela no Prefect com a chave `coleta-<data>` e `indenizacao-<data>`. | Para uma contestação, é possível mostrar o dado de cada fonte, a série diária usada no acumulado, a regra aplicada e a execução que tomou a decisão. O banco é acessado pela rede, então qualquer worker o lê. |
| **Chave exposta** | Chave no Secret Block `owm-api-key`, lida dentro da task. Nenhum `raise_for_status()`. Exceções de rede são convertidas em mensagens próprias com `from None`. O `.env` com a chave está no `.gitignore`. | O código e o repositório não contêm a chave. As mensagens de erro não reproduzem a URL com `appid`. A troca da chave é feita no servidor, sem novo deploy. |

### Comunicação entre os pipelines

Os flows não se chamam. A Automation reage ao evento `prefect.flow-run.Completed` dos flow runs do deployment `coleta-diaria` e passa apenas `id_coleta = {{ event.resource.id }}`. Uma coleta que termina Failed emite `prefect.flow-run.Failed` e não dispara nada. Os dados de 40 apólices e 20 municípios não cabem com folga em uma Variable de 5.000 caracteres e cresceriam com a carteira, por isso trafegam pelo banco de auditoria.

## 4. Consultar a auditoria

```powershell
docker compose exec postgres psql -U calango -d calango -c "SELECT data_referencia, status, total_municipios, municipios_falha, municipios_suspeitos FROM coleta_execucao ORDER BY iniciada_em;"
docker compose exec postgres psql -U calango -d calango -c "SELECT apolice, municipio, chuva_30d_mm, limite_chuva_mm, decisao, valor_indenizacao FROM decisao_apolice WHERE data_referencia = '2026-12-20' ORDER BY decisao, apolice;"
```

Nunca versionar a chave do OpenWeatherMap. Em caso de exposição, gerar uma nova chave no painel do OpenWeatherMap e atualizar o bloco `owm-api-key`.
