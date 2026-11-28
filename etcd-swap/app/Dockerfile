FROM python:3.11-slim

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY etcd_client.py orchestrator.py main.py ./
COPY templates ./templates

# /data 存换机回执状态，/control 是与 etcd 容器共享的控制卷
RUN mkdir -p /data /control
EXPOSE 8080
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
