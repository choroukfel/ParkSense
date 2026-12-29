FROM apache/superset:4.1.2
USER root
COPY docker/certs/ /usr/local/share/ca-certificates/
RUN update-ca-certificates && PIP_CERT=/etc/ssl/certs/ca-certificates.crt pip install --no-cache-dir psycopg2-binary==2.9.10
COPY docker/superset/superset_config.py /app/pythonpath/superset_config.py
USER superset
CMD ["bash", "-c", "superset db upgrade && (superset fab create-admin --username admin --firstname ParkSense --lastname Admin --email admin@parksense.local --password \"$SUPERSET_ADMIN_PASSWORD\" || true) && superset init && python /app/parksense/bootstrap.py && exec gunicorn -w 1 --threads 8 --timeout 120 -b 0.0.0.0:8088 'superset.app:create_app()'"]
