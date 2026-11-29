# Image unique pour : spark-master, spark-worker-1/2 et jupyter (driver PySpark).
# Avoir la MÊME version de Spark et de Python partout est obligatoire (driver = executors).
FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.10
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps ca-certificates \
 && rm -rf /var/lib/apt/lists/*

# --- Apache Spark (distribution précompilée Hadoop 3, Scala 2.12) ---
RUN curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
    | tar -xz -C /opt \
 && mv /opt/spark-${SPARK_VERSION}-bin-hadoop3 /opt/spark \
 && ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip)" /opt/spark/python/lib/py4j-src.zip

# --- Connecteur S3A (MinIO) : versions alignées sur Hadoop 3.3.4 embarqué dans Spark 3.5 ---
RUN curl -fsSL -o /opt/spark/jars/hadoop-aws-${HADOOP_AWS_VERSION}.jar \
      "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
 && curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar \
      "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"

ENV SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PATH=/opt/spark/bin:$PATH

# --- Outils Python (Jupyter + producteur Kafka pour la Partie 4) ---
RUN pip install --no-cache-dir jupyterlab kafka-python pandas matplotlib

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

WORKDIR /workspace
