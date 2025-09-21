FROM apache/airflow:3.0.0

USER root

RUN apt-get update && apt-get install -y procps curl

# Create airflow user with specific UID if it doesn't exist
RUN if ! id -u 1000 &>/dev/null; then \
    useradd -m -u 1000 -s /bin/bash airflow_user || true; \
    fi

# Java JDK 8 instalación personalizada
RUN curl https://repo.huaweicloud.com/java/jdk/8u202-b08/jdk-8u202-linux-x64.tar.gz -o /tmp/jdk-8u202-linux-x64.tar.gz \
    && mkdir -p /opt/java \
    && tar -xvzf /tmp/jdk-8u202-linux-x64.tar.gz -C /opt/java

ENV JAVA_HOME=/opt/java/jdk1.8.0_202
ENV PATH=$JAVA_HOME/bin:$PATH

# Copia entrypoint para setear ulimit
COPY entrypoint.sh /custom_entrypoint.sh
RUN chmod +x /custom_entrypoint.sh

USER airflow

# Instalación de airflow y librerías python necesarias
RUN pip install "apache-airflow==${AIRFLOW_VERSION}" --no-cache-dir apache-airflow-providers-apache-spark apache-airflow[amazon] seaborn matplotlib

ENTRYPOINT ["/custom_entrypoint.sh"]
CMD ["bash"]
