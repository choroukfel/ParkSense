"""Catalogue : compare governance/catalogue.yml au lakehouse, puis le pousse dans OpenMetadata.

    python -m parksense.jobs.catalogue --check     toute table du lakehouse est-elle documentée ?
    python -m parksense.jobs.catalogue --push      idem, puis envoi à OpenMetadata (idempotent)
"""
import argparse
import base64
import os
import sys
from pathlib import Path

import requests
import yaml

from parksense.config import LAKE

CATALOGUE = Path(os.getenv("CATALOGUE_FILE", "/app/governance/catalogue.yml"))
URL = os.getenv("OPENMETADATA_URL", "http://openmetadata:8585") + "/api/v1"
SERVICE, DATABASE = "parksense", "lakehouse"
TYPES = {"string": "STRING", "integer": "INT", "long": "BIGINT", "double": "DOUBLE", "float": "FLOAT", "boolean": "BOOLEAN",
         "date": "DATE", "timestamp": "TIMESTAMP", "timestamp_ntz": "TIMESTAMP", "binary": "BINARY", "short": "SMALLINT",
         "byte": "TINYINT"}


def load() -> dict:
    return yaml.safe_load(CATALOGUE.read_text(encoding="utf-8"))


def lake_tables() -> set[str]:
    return {f"{layer}.{p.parent.name}" for layer in ("bronze", "silver", "gold")
            for p in Path(LAKE, layer).glob("*/_delta_log")}


def entry(cat: dict, full: str) -> dict:
    layer, name = full.split(".")
    return cat["tables"][layer][name]


def column(cat: dict, spec: dict, field: dict) -> dict:
    """Colonne au format OpenMetadata. `field` vient du schéma JSON de Spark."""
    kind = field["type"]
    known = cat["columns"].get(field["name"], {})
    pii = spec.get("pii", {}).get(field["name"], known.get("pii"))
    out = {"name": field["name"], "description": known.get("description", ""),
           "tags": [{"tagFQN": f"PII.{pii}", "source": "Classification", "labelType": "Manual", "state": "Confirmed"}] if pii else []}
    if isinstance(kind, dict):                                   # struct, map, array : les types imbriqués restent en texte
        out |= {"dataType": kind["type"].upper(), "dataTypeDisplay": kind["type"]}
        if kind["type"] == "array":
            out["arrayDataType"] = TYPES.get(kind["elementType"], "STRUCT") if isinstance(kind["elementType"], str) else "STRUCT"
    elif kind.startswith("decimal"):
        precision, scale = kind[8:-1].split(",")
        out |= {"dataType": "DECIMAL", "precision": int(precision), "scale": int(scale)}
    else:
        out["dataType"] = TYPES[kind]
    return out


def undocumented(cat: dict, present: set[str]) -> list[str]:
    known = {f"{layer}.{t}" for layer, tables in cat["tables"].items() for t in tables}
    return sorted(present - known)


class OpenMetadata:
    def __init__(self):
        password = os.getenv("OPENMETADATA_PASSWORD", "admin")
        r = requests.post(f"{URL}/users/login", timeout=30, json={
            "email": "admin@open-metadata.org", "password": base64.b64encode(password.encode()).decode()})
        r.raise_for_status()
        self.http = requests.Session()
        self.http.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"

    def put(self, path: str, body: dict) -> dict:
        r = self.http.put(f"{URL}/{path}", json=body, timeout=60)
        if not r.ok:
            raise SystemExit(f"PUT {path} {body.get('name', '')} -> {r.status_code} {r.text[:500]}")
        return r.json() if r.content else {}


def push(cat: dict, schemas: dict[str, list[dict]]) -> None:
    om = OpenMetadata()
    teams = {k: om.put("teams", {"name": o["name"], "description": o["description"], "teamType": "Group"})["id"]
             for k, o in cat["owners"].items()}
    om.put("services/databaseServices", {"name": SERVICE, "serviceType": "DeltaLake", "description": "Lakehouse Delta de ParkSense (/lake)"})
    om.put("databases", {"name": DATABASE, "service": SERVICE})
    for layer, spec in cat["layers"].items():
        om.put("databaseSchemas", {"name": layer, "database": f"{SERVICE}.{DATABASE}", "description": spec["description"]})
    ids = {}
    for full, fields in sorted(schemas.items()):
        layer, name = full.split(".")
        spec = entry(cat, full)
        keep = spec.get("retention", cat["layers"][layer]["retention"])
        body = {"name": name, "databaseSchema": f"{SERVICE}.{DATABASE}.{layer}", "description": spec["description"],
                "tableType": "Regular", "owners": [{"id": teams[spec["owner"]], "type": "team"}],
                "columns": [column(cat, spec, f) for f in fields]}
        ids[full] = om.put("tables", body | ({"retentionPeriod": keep} if keep else {}))["id"]
    edges = [(up, full) for full in ids for up in entry(cat, full).get("upstream", []) if up in ids]
    for up, down in edges:
        om.put("lineage", {"edge": {"fromEntity": {"id": ids[up], "type": "table"}, "toEntity": {"id": ids[down], "type": "table"}}})
    print(f"OpenMetadata : {len(ids)} tables, {len(edges)} liens de lignage, {len(teams)} propriétaires")


def main() -> None:
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--push", action="store_true")
    args = ap.parse_args()
    cat, present = load(), lake_tables()
    if missing := undocumented(cat, present):
        sys.exit(f"Tables sans description dans catalogue.yml : {', '.join(missing)}")
    print(f"{len(present)} tables du lakehouse, toutes documentées")
    if args.push:
        from parksense import spark as sp
        spark = sp.get_spark("catalogue")
        push(cat, {t: sp.read(spark, f"{LAKE}/{t.replace('.', '/')}").schema.jsonValue()["fields"] for t in sorted(present)})
        spark.stop()


if __name__ == "__main__":
    main()
