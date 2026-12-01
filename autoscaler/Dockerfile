FROM docker:27.5.1-cli
# CLI do Docker + plugin compose ja vem na imagem; Python para a logica
RUN apk add --no-cache python3 py3-psycopg2 tzdata
COPY autoscaler.py /app/autoscaler.py
CMD ["python3", "-u", "/app/autoscaler.py"]
