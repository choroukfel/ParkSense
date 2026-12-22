# Kafka Connect = l'image Kafka déjà utilisée par le broker + le plugin Debezium PostgreSQL
# (l'image officielle debezium/connect pèse 700 Mo de plus pour des connecteurs inutiles ici).
FROM python:3.11-slim AS plugins
COPY docker/certs/ /usr/local/share/ca-certificates/
RUN update-ca-certificates
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
RUN python -c "import urllib.request,tarfile;f,_=urllib.request.urlretrieve('https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.0.8.Final/debezium-connector-postgres-3.0.8.Final-plugin.tar.gz');tarfile.open(f).extractall('/plugins',filter='data')"

FROM apache/kafka:3.9.1
USER root
COPY --from=plugins /plugins /opt/plugins
RUN mkdir -p /opt/plugins/file && cp /opt/kafka/libs/connect-file-*.jar /opt/plugins/file/
COPY docker/connect/connect.properties /opt/connect.properties
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]
