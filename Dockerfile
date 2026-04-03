FROM python:3.12-slim

WORKDIR /app

# Dependências do sistema necessárias para psycopg2-binary
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Instala dependências Python
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia código-fonte
COPY . .

# Script de entrada: aguarda o banco estar pronto e executa o pipeline
CMD ["python", "main.py"]
