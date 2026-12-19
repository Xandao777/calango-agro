FROM prefecthq/prefect:3.7.6-python3.12
WORKDIR /app
ENV PYTHONUNBUFFERED=1 TZ=America/Sao_Paulo
COPY calango /app/calango
COPY carteira.csv /app/carteira.csv
COPY deploy.py /app/deploy.py
