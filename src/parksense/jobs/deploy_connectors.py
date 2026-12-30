"""Déclare les connecteurs Kafka Connect (idempotent) : Debezium et un lecteur par fichier de référence.

    python -m parksense.jobs.deploy_connectors
    python -m parksense.jobs.deploy_connectors --reload   -> relit les CSV depuis le début (après régénération)
"""
import json
import os
import sys
import time

import requests

from parksense.config import REFERENCES

CONNECT = os.getenv("CONNECT_URL", "http://connect:8083")
CONFIG = os.getenv("CONNECT_CONFIG_DIR", "/app/infra/connect")


def file_source(name: str) -> dict:
    return {"connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector", "tasks.max": "1",
            "file": f"/data/reference/{name}.csv", "topic": f"parking.reference.{name}",
            "value.converter": "org.apache.kafka.connect.storage.StringConverter"}


def call(method: str, path: str, **kw) -> requests.Response:
    for _ in range(30):                              # 409 = rééquilibrage en cours dans Kafka Connect
        r = requests.request(method, f"{CONNECT}{path}", timeout=30, **kw)
        if r.status_code != 409:
            break
        time.sleep(2)
    if not r.ok:
        raise SystemExit(f"{method} {path} -> {r.status_code} {r.text[:400]}")
    return r


def wait_running(names: list[str], timeout: int = 90) -> None:
    deadline, last = time.time() + timeout, {}
    while time.time() < deadline:
        for n in names:
            s = requests.get(f"{CONNECT}/connectors/{n}/status", timeout=30)
            if s.ok:
                body = s.json()
                last[n] = [body["connector"]["state"]] + [t["state"] for t in body["tasks"]]
                for t in body["tasks"]:
                    if t["state"] == "FAILED":
                        raise SystemExit(f"{n} en échec :\n{t['trace'][:1500]}")
        if len(last) == len(names) and all(len(v) > 1 and set(v) == {"RUNNING"} for v in last.values()):
            return print("Connecteurs actifs :", ", ".join(names))
        time.sleep(2)
    raise SystemExit(f"Connecteurs non démarrés : {last}")


def main() -> None:
    with open(f"{CONFIG}/debezium-fines.json", encoding="utf-8") as f:
        connectors = {"fines-cdc": json.load(f)}
    files = {f"reference-{n}": file_source(n) for n in REFERENCES}
    if "--reload" in sys.argv:
        existing = call("GET", "/connectors").json()
        for n in set(files) & set(existing):
            call("PUT", f"/connectors/{n}/stop")
            time.sleep(1)
            call("DELETE", f"/connectors/{n}/offsets")
            call("PUT", f"/connectors/{n}/resume")
    for name, cfg in (connectors | files).items():
        call("PUT", f"/connectors/{name}/config", json=cfg)
    wait_running(list(connectors | files))


if __name__ == "__main__":
    main()
