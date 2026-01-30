FROM python:3.10-slim-bullseye

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-11-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64

WORKDIR /volcano_project

COPY dashboard/requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements.txt

RUN mkdir -p /volcano_project/spark
COPY spark/volcano_dashboard.py /volcano_project/spark/volcano_dashboard.py

EXPOSE 8501

ENTRYPOINT ["streamlit", "run", "/volcano_project/spark/volcano_dashboard.py", "--server.port=8501", "--server.address=0.0.0.0"]
