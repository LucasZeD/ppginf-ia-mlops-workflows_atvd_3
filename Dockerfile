# Imagem dos workers e da ferramenta de deploy.
# Partir da imagem oficial na mesma versão do servidor evita incompatibilidade
# de API entre cliente e servidor Prefect.
FROM prefecthq/prefect:3.7.6-python3.12

# Instalar apenas as bibliotecas usadas pelos flows, com versões fixas para que
# a imagem reconstruída em outra máquina tenha o mesmo comportamento.
RUN pip install --no-cache-dir "requests==2.32.5" "psycopg[binary]==3.2.13" "pytest==8.4.2"

# Copiar o código para dentro da imagem. O deployment aponta para este
# diretório (passo pull do prefect.yaml), de modo que o worker não depende de
# repositório Git, volume compartilhado ou armazenamento remoto para obter o
# código: basta a imagem.
WORKDIR /opt/prefect/calango
COPY calango/ ./calango/
COPY flows/ ./flows/
COPY dados/ ./dados/
COPY scripts/ ./scripts/
COPY tests/ ./tests/
COPY prefect.yaml ./

# Tornar o pacote calango importável pelos flows carregados por entrypoint.
ENV PYTHONPATH=/opt/prefect/calango
