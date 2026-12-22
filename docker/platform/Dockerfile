# Image commune de ParkSense : Spark + Delta + Great Expectations + clients Kafka, PostgreSQL et MLflow.
# Une seule image = une seule version de chaque bibliothèque pour le batch, le streaming et l'orchestration.
FROM eclipse-temurin:17-jre-jammy AS jre

FROM python:3.11-slim
COPY --from=jre /opt/java/openjdk /opt/java
COPY docker/certs/ /usr/local/share/ca-certificates/
RUN update-ca-certificates
ENV JAVA_HOME=/opt/java PATH=/opt/java/bin:$PATH \
    PIP_CERT=/etc/ssl/certs/ca-certificates.crt \
    REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_DEFAULT_TIMEOUT=60 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

# PySpark pèse 317 Mo : sur une connexion instable, pip reprend le téléchargement au lieu de repartir de zéro
RUN pip install --no-cache-dir -U "pip>=25.1"
ENV PIP_RESUME_RETRIES=30 PIP_RETRIES=15
RUN --mount=type=cache,target=/root/.cache/pip pip install pyspark==3.5.5
COPY docker/platform/requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip pip install -r /tmp/requirements.txt
COPY docker/platform/fetch_jars.py /tmp/fetch_jars.py
RUN python /tmp/fetch_jars.py

# Contrôle d'accès par rôle sur le lakehouse : un groupe POSIX par couche.
#   administrateur -> bronze, silver, gold | data engineer -> silver, gold | analyste -> gold
RUN groupadd -g 2001 lake_bronze && groupadd -g 2002 lake_silver && groupadd -g 2003 lake_gold \
 && useradd -u 1001 -m -G lake_bronze,lake_silver,lake_gold ps_admin \
 && useradd -u 1002 -m -G lake_silver,lake_gold ps_engineer \
 && useradd -u 1003 -m -G lake_gold ps_analyst \
 && mkdir -p /lake /app && chown ps_admin:ps_admin /lake

WORKDIR /app
ENV PYTHONPATH=/app/src
COPY src /app/src
USER ps_admin
CMD ["bash"]
