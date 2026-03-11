FROM python:3.10-slim-bookworm

# 1. Install Java and Docker CLI
RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    procps \
    curl \
    tar \
    && rm -rf /var/lib/apt/lists/*

RUN ARCH=$(dpkg --print-architecture) && \
    if [ "$ARCH" = "arm64" ]; then DOCKER_ARCH="aarch64"; else DOCKER_ARCH="x86_64"; fi && \
    DOCKER_VERSION="26.0.0" && \
    echo "Installing Docker CLI $DOCKER_VERSION for $DOCKER_ARCH..." && \
    curl -fsSL "https://download.docker.com/linux/static/stable/${DOCKER_ARCH}/docker-${DOCKER_VERSION}.tgz" -o docker.tgz && \
    tar xzvf docker.tgz --strip 1 -C /usr/bin/ docker/docker && \
    rm docker.tgz && \
    docker --version

RUN target_java_dir=$(ls -d /usr/lib/jvm/java-17-openjdk-* | head -n 1) && \
    ln -s $target_java_dir /opt/java_home && \
    echo "Found Java at: $target_java_dir linked to /opt/java_home"

ENV JAVA_HOME=/opt/java_home
ENV PATH=$JAVA_HOME/bin:$PATH

RUN pip install dagster dagster-webserver dagster-postgres dagster-docker pandas pyspark==3.5.1

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark

WORKDIR /opt/dagster/app

COPY dagster.yaml /opt/dagster/dagster_home/dagster.yaml
COPY workspace.yaml /opt/dagster/app/workspace.yaml
COPY dagster_resources /opt/dagster/app/dagster_resources

ENV DAGSTER_HOME=/opt/dagster/dagster_home
RUN mkdir -p $DAGSTER_HOME

EXPOSE 3000