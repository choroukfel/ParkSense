#!/bin/bash
# Bases, rôles et droits. Exécuté une seule fois, à la création du volume.
set -e
psql -v ON_ERROR_STOP=1 -U postgres <<SQL
CREATE ROLE ps_serving  LOGIN PASSWORD '${SERVING_PASSWORD}';   -- écrit Gold dans la base de service
CREATE ROLE ps_analyst  LOGIN PASSWORD '${ANALYST_PASSWORD}';   -- lit Gold uniquement
CREATE ROLE ps_engineer LOGIN PASSWORD '${ENGINEER_PASSWORD}';  -- lit Silver et Gold
CREATE DATABASE serving  OWNER ps_serving;
CREATE DATABASE airflow  OWNER ps_serving;
CREATE DATABASE superset OWNER ps_serving;
SQL

psql -v ON_ERROR_STOP=1 -U postgres -d serving <<'SQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA gold       AUTHORIZATION ps_serving;
CREATE SCHEMA silver     AUTHORIZATION ps_serving;
GRANT USAGE ON SCHEMA gold   TO ps_analyst, ps_engineer;
GRANT USAGE ON SCHEMA silver TO ps_engineer;
ALTER DEFAULT PRIVILEGES FOR ROLE ps_serving IN SCHEMA gold   GRANT SELECT ON TABLES TO ps_analyst, ps_engineer;
ALTER DEFAULT PRIVILEGES FOR ROLE ps_serving IN SCHEMA silver GRANT SELECT ON TABLES TO ps_engineer;
SQL
