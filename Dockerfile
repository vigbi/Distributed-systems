# One image for api, worker and mockllm; compose picks the command.
FROM python:3.12-slim
WORKDIR /relay
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY worker worker
COPY mockllm mockllm
ENV PYTHONUNBUFFERED=1
