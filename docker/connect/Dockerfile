# Kafka Connect = l'image Kafka déjà utilisée par le broker, avec son lecteur de fichiers.
FROM apache/kafka:3.9.1
USER root
RUN mkdir -p /opt/plugins/file && cp /opt/kafka/libs/connect-file-*.jar /opt/plugins/file/
COPY docker/connect/connect.properties /opt/connect.properties
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]
