# Spark 3.5 + Delta Lake 3.2 image for the Chicago Food Inspections lakehouse.
FROM python:3.11-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
 && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Pre-fetch the Delta jars into the Ivy cache so runs work offline.
RUN python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; \
s = configure_spark_with_delta_pip(SparkSession.builder.master('local[1]')).getOrCreate(); print(s.version); s.stop()"

WORKDIR /workspace
CMD ["bash"]
