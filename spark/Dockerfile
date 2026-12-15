FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless curl procps && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Pre-download MySQL & PostgreSQL JDBC drivers so Spark runs offline
RUN mkdir -p /opt/spark-jars && \
    curl -fSL https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar -o /opt/spark-jars/mysql-connector-j-8.4.0.jar && \
    curl -fSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar -o /opt/spark-jars/postgresql-42.7.4.jar

COPY jobs/ ./jobs/
