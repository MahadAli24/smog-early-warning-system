
FROM spark:4.2.1-scala2.13-java17-python3-ubuntu

USER root

ENV PATH="/opt/spark/bin:${PATH}"
ENV HOME="/opt/spark-home"
ENV SPARK_USER=spark
ENV IVY_HOME=/opt/spark-data/ivy

WORKDIR /opt/spark-app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY kafka_stream.py .

RUN mkdir -p /opt/spark-data/checkpoints \
             /opt/spark-data/ivy \
             /opt/spark-home \
    && chown -R 185:185 /opt/spark-app \
                       /opt/spark-data \
                       /opt/spark-home

USER 185


CMD ["spark-submit", \
     "--master", "local[2]", \
     "--driver-memory", "1g", \
     "--conf", "spark.hadoop.fs.defaultFS=file:///", \
     "--conf", "spark.hadoop.dfs.replication=1", \
     "--conf", "spark.jars.ivy=/opt/spark-data/ivy", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1", \
     "/opt/spark-app/kafka_stream.py"]

