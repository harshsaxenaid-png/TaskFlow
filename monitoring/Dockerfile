FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY monitoring/requirements.txt ./monitoring/requirements.txt
RUN pip install --upgrade pip && pip install -r monitoring/requirements.txt

COPY monitoring ./monitoring
RUN mkdir -p /app/.streamlit && cp /app/monitoring/.streamlit/config.toml /app/.streamlit/config.toml

EXPOSE 8501

CMD ["streamlit", "run", "monitoring/dashboard.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]

