FROM python:3.12-slim
WORKDIR /opt/ati
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY pyproject.toml ./
COPY agent_traffic ./agent_traffic
RUN pip install --no-cache-dir ".[production]" \
    && useradd --create-home --uid 10001 ati
USER ati
EXPOSE 8080
CMD ["uvicorn", "agent_traffic.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
