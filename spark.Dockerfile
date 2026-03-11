
FROM apache/spark:3.5.1-scala2.12-java17-python3-r-ubuntu

USER root

RUN pip install --no-cache-dir \
    pyspark==3.5.1 \
    pydeequ==1.1.0 \
    psycopg2-binary \
    boto3 \
    pandas \
    pyarrow

# Tạo thư mục chứa jars
ENV SPARK_JARS_DIR=/opt/spark/jars
ENV SPARK_CONF_DIR=/opt/spark/conf

COPY spark-jars/*.jar ${SPARK_JARS_DIR}/

# Copy cấu hình mặc định
COPY spark-config/spark-defaults.conf ${SPARK_CONF_DIR}/spark-defaults.conf

COPY hive-config/core-site.xml ${SPARK_CONF_DIR}/core-site.xml
COPY hive-config/hive-site.xml ${SPARK_CONF_DIR}/hive-site.xml

WORKDIR /opt/spark/work-dir

USER 185