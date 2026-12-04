FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY s3_export_checker.py .
RUN mkdir /out && useradd --create-home checker && chown checker /out
USER checker
ENTRYPOINT ["python", "/app/s3_export_checker.py"]
