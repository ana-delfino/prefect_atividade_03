# Mesma versão do server.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/prefect
ENV PYTHONPATH=/opt/prefect

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Código e carteira vão dentro da imagem: mudou algo aqui, refaça o build.
COPY . .

CMD ["prefect", "worker", "start", "--pool", "calango-agro", "--type", "process"]
