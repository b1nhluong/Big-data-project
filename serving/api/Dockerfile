# [TV4] Image cho API gợi ý — build từ gốc repo:
#   docker build -f serving/api/Dockerfile -t shoppulse/api:1.0 .
FROM python:3.11-slim
WORKDIR /app
ENV PYTHONPATH=/app SHOPPULSE_PROFILE=k8s PYTHONUNBUFFERED=1
COPY serving/api/requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir -r /tmp/req.txt && useradd -r -u 10001 app
COPY conf/ conf/
COPY shoppulse/__init__.py shoppulse/config.py shoppulse/
COPY serving/__init__.py serving/
COPY serving/api/ serving/api/
USER 10001
EXPOSE 8000
HEALTHCHECK CMD python -c "import urllib.request;urllib.request.urlopen('http://localhost:8000/health',timeout=3)"
CMD ["uvicorn", "serving.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
