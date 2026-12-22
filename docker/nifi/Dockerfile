# NiFi officiel + autorités locales éventuelles (voir docker/certs/README.md) dans le magasin de confiance Java.
FROM apache/nifi:2.4.0
USER root
COPY docker/certs/ /tmp/certs/
RUN J="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"; \
    for c in /tmp/certs/*.crt; do [ -e "$c" ] || continue; \
      "$J/bin/keytool" -importcert -noprompt -cacerts -storepass changeit -alias "$(basename "$c")" -file "$c"; done
USER nifi
