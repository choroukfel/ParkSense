"""Crée le flux NiFi par son API REST (idempotent : le groupe existant est remplacé).

    InvokeHTTP (API Melbourne, 1/min) -> UpdateRecord (observed_at, source) -> PublishKafka (1 message par place)

Décrire le flux en code plutôt qu'à la souris le rend relisible, versionné et reproductible.
"""
import json
import os
import time

import requests
import urllib3

from parksense.config import KAFKA, TOPIC_SENSORS

urllib3.disable_warnings()       # certificat auto-signé de NiFi, joint uniquement sur le réseau Docker interne
URL = os.getenv("NIFI_URL", "https://nifi:8443/nifi-api")
SOURCE = ("https://data.melbourne.vic.gov.au/api/explore/v2.1/catalog/datasets/"
          "on-street-parking-bay-sensors/exports/json")
GROUP = "ParkSense - capteurs vers Kafka"
nullable = lambda name, kind: {"name": name, "type": ["null", kind], "default": None}
# Schéma explicite plutôt qu'inféré : l'inférence de NiFi échoue au-delà de 1 Mo (« Resetting to invalid mark »),
# et un champ renommé par la ville se verrait tout de suite en quarantaine.
SCHEMA = json.dumps({"type": "record", "name": "capteur", "fields": [
    nullable("lastupdated", "string"), nullable("status_timestamp", "string"), nullable("zone_number", "int"),
    nullable("status_description", "string"), nullable("kerbsideid", "string"),
    {"name": "location", "default": None, "type": ["null", {"type": "record", "name": "position", "fields": [
        nullable("lon", "double"), nullable("lat", "double")]}]},
    nullable("observed_at", "string"), nullable("source", "string")]})
S = requests.Session()
S.verify = False
REV = {"revision": {"version": 0}}


def api(method: str, path: str, **kw):
    r = S.request(method, URL + path, timeout=60, **kw)
    if not r.ok:
        raise SystemExit(f"{method} {path} -> {r.status_code} {r.text[:600]}")
    return r.json() if r.text else {}


def login() -> None:
    # REQUESTS_CA_BUNDLE prime sur verify=False : on l'écarte pour cet appel interne
    S.trust_env = False
    for _ in range(60):
        try:
            r = S.post(f"{URL}/access/token", timeout=10,
                       data={"username": "parksense", "password": os.environ["NIFI_PASSWORD"]})
            if r.status_code == 201:
                S.headers["Authorization"] = f"Bearer {r.text}"
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    raise SystemExit("NiFi ne répond pas après 5 minutes.")


def set_state(kind: str, item: dict, state: str) -> None:
    rev = api("GET", f"/{kind}/{item['id']}")["revision"]
    api("PUT", f"/{kind}/{item['id']}/run-status", json={"revision": rev, "state": state})


def remove_existing(root: str) -> None:
    for g in api("GET", f"/process-groups/{root}/process-groups")["processGroups"]:
        if g["component"]["name"] != GROUP:
            continue
        gid = g["id"]
        api("PUT", f"/flow/process-groups/{gid}", json={"id": gid, "state": "STOPPED"})
        time.sleep(3)
        req = api("POST", f"/process-groups/{gid}/empty-all-connections-requests")["dropRequest"]["id"]
        time.sleep(1)
        api("DELETE", f"/process-groups/{gid}/empty-all-connections-requests/{req}")
        api("PUT", f"/flow/process-groups/{gid}/controller-services", json={"id": gid, "state": "DISABLED"})
        time.sleep(3)
        rev = api("GET", f"/process-groups/{gid}")["revision"]
        api("DELETE", f"/process-groups/{gid}?version={rev['version']}")


def bundles(kind: str) -> dict:
    return {t["type"]: t["bundle"] for t in api("GET", f"/flow/{kind}-types")[
        "processorTypes" if kind == "processor" else "controllerServiceTypes"]}


def resolve(props: dict, descriptors: dict, owner: str) -> dict:
    """Accepte les noms affichés à l'écran et les traduit en noms internes.

    NiFi prend toute propriété inconnue pour une propriété dynamique (InvokeHTTP en fait un en-tête HTTP) :
    une faute de frappe passerait inaperçue. On la refuse donc ici, sauf les chemins de champ (/champ).
    """
    names = {d["displayName"]: n for n, d in descriptors.items()} | {n: n for n in descriptors}
    unknown = [k for k in props if k not in names and not k.startswith("/")]
    if unknown:
        raise SystemExit(f"{owner} : propriétés inconnues {unknown}. Connues : {sorted(names)}")
    return {names.get(k, k): v for k, v in props.items()}


def main() -> None:
    login()
    root = api("GET", "/flow/process-groups/root")["processGroupFlow"]["id"]
    remove_existing(root)
    gid = api("POST", f"/process-groups/{root}/process-groups",
              json={**REV, "component": {"name": GROUP, "position": {"x": 0, "y": 0}}})["id"]
    ptypes, stypes = bundles("processor"), bundles("controller-service")

    def service(cls: str, name: str, props: dict) -> str:
        full = next(t for t in stypes if t.endswith("." + cls))
        s = api("POST", f"/process-groups/{gid}/controller-services", json={**REV, "component": {
            "type": full, "bundle": stypes[full], "name": name}})
        api("PUT", f"/controller-services/{s['id']}", json={"revision": s["revision"], "component": {
            "id": s["id"], "properties": resolve(props, s["component"]["descriptors"], name)}})
        return s["id"]

    def processor(cls: str, name: str, y: int, props: dict, auto: list[str], schedule: str = "0 sec") -> dict:
        full = next(t for t in ptypes if t.endswith("." + cls))
        p = api("POST", f"/process-groups/{gid}/processors", json={**REV, "component": {
            "type": full, "bundle": ptypes[full], "name": name, "position": {"x": 0, "y": y}}})
        known = {r["name"] for r in p["component"]["relationships"]}
        if unknown := set(auto) - known:
            raise SystemExit(f"{name} : relations inconnues {unknown}. Connues : {known}")
        return api("PUT", f"/processors/{p['id']}", json={"revision": p["revision"], "component": {
            "id": p["id"], "config": {
                "properties": resolve(props, p["component"]["config"]["descriptors"], name),
                "autoTerminatedRelationships": auto, "schedulingPeriod": schedule, "penaltyDuration": "20 sec"}}})

    def connect(a: dict, b: dict, rels: list[str]) -> None:
        end = lambda p: {"id": p["id"], "groupId": gid, "type": "PROCESSOR"}
        api("POST", f"/process-groups/{gid}/connections", json={**REV, "component": {
            "source": end(a), "destination": end(b), "selectedRelationships": rels,
            "backPressureObjectThreshold": 60}})

    reader = service("JsonTreeReader", "Lecteur JSON", {
        "Schema Access Strategy": "schema-text-property", "Schema Text": SCHEMA})
    writer = service("JsonRecordSetWriter", "Écriture JSON", {"Schema Write Strategy": "no-schema"})
    kafka = service("Kafka3ConnectionService", "Kafka ParkSense", {"bootstrap.servers": KAFKA})

    fetch = processor("InvokeHTTP", "Interroger l'API des capteurs", 0, {
        "HTTP Method": "GET", "HTTP URL": SOURCE, "Connection Timeout": "10 secs", "Socket Read Timeout": "40 secs"},
        ["Original", "Failure", "No Retry", "Retry"], "60 sec")
    stamp = processor("UpdateRecord", "Horodater le relevé", 220, {
        "Record Reader": reader, "Record Writer": writer, "Replacement Value Strategy": "literal-value",
        "/observed_at": "${now():format(\"yyyy-MM-dd'T'HH:mm:00'+00:00'\", 'UTC')}",
        "/source": "melbourne_api"}, ["failure"])
    publish = processor("PublishKafka", "Publier dans parking.sensors.raw", 440, {
        "Kafka Connection Service": kafka, "Topic Name": TOPIC_SENSORS, "Record Reader": reader,
        "Record Writer": writer, "Message Key Field": "kerbsideid", "compression.type": "zstd",
        "Transactions Enabled": "false"}, ["success"])
    connect(fetch, stamp, ["Response"])
    connect(stamp, publish, ["success"])
    connect(publish, publish, ["failure"])       # Kafka indisponible : le relevé patiente et repart, rien n'est perdu

    for _ in range(20):
        states = [api("GET", f"/controller-services/{s}") for s in (reader, writer, kafka)]
        if all(s["component"]["validationStatus"] == "VALID" for s in states):
            break
        time.sleep(1)
    for s in states:
        if s["component"]["validationStatus"] != "VALID":
            raise SystemExit(f"{s['component']['name']} invalide : {s['component'].get('validationErrors')}")
        set_state("controller-services", s, "ENABLED")
    for p in (publish, stamp, fetch):
        for _ in range(20):
            c = api("GET", f"/processors/{p['id']}")["component"]
            if c["validationStatus"] == "VALID":
                break
            time.sleep(1)
        else:
            raise SystemExit(f"{c['name']} invalide : {c.get('validationErrors')}")
        set_state("processors", p, "RUNNING")
    print(f"Flux NiFi démarré : {GROUP}")


if __name__ == "__main__":
    main()
