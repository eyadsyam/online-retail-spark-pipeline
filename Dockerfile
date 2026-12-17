# One image = Airflow 3 + Java + PySpark.
# Spark runs in local mode (local[*]) inside the same container as Airflow.
FROM apache/airflow:3.4.1-python3.12

# Java is required by Spark (Spark runs on the JVM, PySpark talks to it through Py4J)
USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends default-jre-headless procps \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Back to the normal airflow user to install Python packages
USER airflow
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
