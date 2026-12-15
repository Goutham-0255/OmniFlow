FROM apache/airflow:2.10.2-python3.11

USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless curl procps && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /opt/spark-jars && \
    curl -fSL https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar -o /opt/spark-jars/mysql-connector-j-8.4.0.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar -o /opt/spark-jars/postgresql-42.7.4.jar

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    dbt-postgres==1.8.2 \
    mysql-connector-python==9.1.0
