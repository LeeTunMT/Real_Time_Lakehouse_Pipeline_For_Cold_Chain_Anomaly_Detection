# FROM custom-flink-2.0.1:latest
FROM custom-flink:1.20.0

USER root
RUN mkdir -p /opt/flink/plugins/metrics-prometheus
COPY flink-jars/flink-metrics-prometheus-1.20.0.jar /opt/flink/plugins/metrics-prometheus/
COPY flink-jars/*.jar /opt/flink/lib/
RUN rm /opt/flink/lib/flink-metrics-prometheus-*.jar
RUN chown -R flink:flink /opt/flink/lib
RUN chown -R flink:flink /opt/flink/plugins
RUN pip3 install redis psycopg2-binary
USER flink