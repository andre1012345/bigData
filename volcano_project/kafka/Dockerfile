FROM python:3.10-slim-bullseye

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /volcano_project

COPY kafka/requirements.txt /tmp/requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements.txt

RUN mkdir -p /volcano_project/kafka
COPY kafka/producer.py /volcano_project/kafka/producer.py

ENTRYPOINT ["python", "/volcano_project/kafka/producer.py"]
