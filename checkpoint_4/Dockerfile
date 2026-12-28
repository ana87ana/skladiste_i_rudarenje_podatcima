FROM bitnami/spark:latest

WORKDIR /app

COPY . /app

CMD ["spark-submit", "--master", "local[*]", "main.py"]