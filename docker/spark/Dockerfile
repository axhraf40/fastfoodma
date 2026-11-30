# Image unique Spark 3.5.3 utilisee par le Master, les 2 Workers et Jupyter
# (meme version de Python/Java partout : obligatoire pour PySpark driver <-> executors)
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# --- Dependances JVM : Kafka, S3A (MinIO), Delta Lake, GraphFrames ---------
ARG MVN=https://repo1.maven.org/maven2
ARG SPK=https://repos.spark-packages.org
RUN set -eux; cd /opt/spark/jars; \
    for u in \
      $MVN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      $MVN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      $MVN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      $MVN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      $MVN/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar \
      $MVN/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar \
      $SPK/graphframes/graphframes/0.8.4-spark3.5-s_2.12/graphframes-0.8.4-spark3.5-s_2.12.jar \
    ; do curl -fsSL -O "$u"; done; ls -la

# --- Dependances Python (driver Jupyter + executors) ------------------------
RUN pip install --no-cache-dir \
      jupyterlab==4.2.5 kafka-python==2.0.2 pandas==2.2.3 pyarrow==17.0.0 \
      matplotlib==3.9.2 networkx==3.3 \
 && pip install --no-cache-dir --no-deps delta-spark==3.2.1

# Le module Python graphframes est embarque dans le jar GraphFrames
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/spark/jars/graphframes-0.8.4-spark3.5-s_2.12.jar
ENV SPARK_HOME=/opt/spark PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

RUN mkdir -p /opt/project /tmp/spark-events && chmod -R 777 /tmp/spark-events /opt/spark/work-dir
WORKDIR /opt/project
