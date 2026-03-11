# hive.Dockerfile
FROM apache/hive:3.1.3

USER root

ENV HIVE_CONF_DIR=/opt/hive/conf
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV HIVE_AUX_JARS_DIR=/opt/hive/aux_jars

COPY hive-jars/*.jar ${HIVE_AUX_JARS_DIR}/

# Copy config files from build context
COPY hive-config/core-site.xml ${HADOOP_CONF_DIR}/core-site.xml
COPY hive-config/hive-site.xml ${HIVE_CONF_DIR}/hive-site.xml

COPY hive-entrypoint.sh /opt/hive/entrypoint.sh
RUN chmod +x /opt/hive/entrypoint.sh

# place aux jars into hive lib/classpath
RUN cp ${HIVE_AUX_JARS_DIR}/* ${HIVE_CONF_DIR}/../lib/ || true \
  && chown -R hive:hive ${HIVE_CONF_DIR} ${HADOOP_CONF_DIR} ${HIVE_AUX_JARS_DIR}

USER hive

ENTRYPOINT ["/opt/hive/entrypoint.sh"]