FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
COPY fastapi_agents/requirements.txt /app/fastapi_agents/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt && \
    pip install --no-cache-dir -r /app/fastapi_agents/requirements.txt
COPY . /app
EXPOSE 8080
