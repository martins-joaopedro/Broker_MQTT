# ---- build: instala as dependências ----
FROM python:3.12-slim AS build
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ---- runtime: imagem final enxuta ----
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=build /install /usr/local
COPY *.py ./
COPY broker/ ./broker/

# forma exec: o Python recebe o SIGTERM direto (desligamento gracioso)
CMD ["python", "main.py"]
