#!/bin/bash
# Test d'intégration : exécute chaque scénario promis par la documentation, sur une plateforme déjà démarrée.
#   bash tests/integration/run.sh        (Linux, macOS ou Git Bash ; environ 10 minutes)
set -euo pipefail
export MSYS_NO_PATHCONV=1
CKPT=/lake/_checkpoints/bronze_sensors_stream
job() { docker compose run --rm -T --no-deps "$@"; }
title() { echo; echo "=== $*"; }
fail() { echo "ÉCHEC : $*"; exit 1; }
rows() { docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -d "$1" -Atc "$2"; }

wait_bronze() {   # attend que Bronze ait tout lu : aucun retard, deux fois de suite
  local ok=0
  for _ in $(seq 1 60); do
    sleep 5
    if docker compose exec -T bronze-stream python - 2>/dev/null <<'P'
import sys, urllib.request
from confluent_kafka import Consumer, TopicPartition
import json, glob, os
c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "wait"})
done = True
for name in ("sensors_stream", "fines_cdc", "reference"):
    commits = {os.path.basename(p) for p in glob.glob(f"/lake/_checkpoints/bronze_{name}/commits/*")}
    if not commits:
        sys.exit(1)
    last = max(commits, key=int)
    offsets = json.loads(open(f"/lake/_checkpoints/bronze_{name}/offsets/{last}").read().splitlines()[-1])
    for topic, parts in offsets.items():
        for p, o in parts.items():
            done &= c.get_watermark_offsets(TopicPartition(topic, int(p)), timeout=10)[1] <= o
sys.exit(0 if done else 1)
P
    then ok=$((ok + 1)); [ $ok -ge 2 ] && return; else ok=0; fi
  done
  fail "Bronze n'a pas rattrapé Kafka"
}

title "Rejeu au maximum, puis arrêt brutal de Bronze en pleine écriture"
docker compose stop nifi >/dev/null 2>&1
job replay --minutes 45 --no-follow | tail -1 &
if docker compose exec -T bronze-stream bash -c "for i in \$(seq 1 1200); do o=\$(ls $CKPT/offsets | sort -n | tail -1); c=\$(ls $CKPT/commits | sort -n | tail -1); [ \"\$o\" != \"\$c\" ] && exit 0; sleep 0.05; done; exit 1"; then
  docker compose kill -s KILL bronze-stream >/dev/null 2>&1; echo "Bronze tué pendant un lot ouvert"
else fail "aucun lot ouvert observé"; fi
wait
docker compose up -d --no-deps bronze-stream >/dev/null 2>&1

title "Rejeu accéléré 10 fois : 5 minutes de relevés en 30 secondes"
t0=$(date +%s); job replay --minutes 5 --speed 10 --no-follow | tail -1; t=$(($(date +%s) - t0))
[ $t -ge 28 ] && [ $t -le 60 ] || fail "durée inattendue : $t s"

title "Rejeu en continu : un relevé par minute"
docker compose run -d --rm --no-deps --name parksense-follow replay --minutes 0 >/dev/null
sleep 130; n=$(docker logs parksense-follow 2>&1 | grep -c envoyé || true); docker rm -f parksense-follow >/dev/null
echo "$n relevés en 130 s"; [ "$n" -ge 2 ] || fail "le rejeu ne suit pas le temps réel"

title "CDC : insertions, mises à jour, suppressions"
job batch python -m parksense.jobs.generate_fines --live 10

title "Référentiels régénérés puis relus depuis le début"
job reference | tail -3

title "Bronze -> Silver"
wait_bronze; job batch 2>&1 | grep -E "historique|flux|amendes|lignes|REFUS|Error"

title "Les mêmes relevés rejoués ne créent pas de doublon"
job replay --minutes 15 --no-follow | tail -1
wait_bronze; job batch python -m parksense.jobs.bronze_to_silver sensors 2>&1 | grep -E "flux|lignes"

title "Source cassée : le lot doit être refusé, puis accepté seulement sur décision explicite"
job batch python /app/tests/integration/broken_batch.py
wait_bronze
if job batch python -m parksense.jobs.bronze_to_silver sensors > /tmp/refus.log 2>&1; then cat /tmp/refus.log; fail "lot cassé accepté"; fi
grep -q "refusé par Great Expectations" /tmp/refus.log || { tail -40 /tmp/refus.log; fail "échec pour une autre raison"; }
echo "Lot refusé, code retour non nul"
job -e QUALITY_GATE=warn batch python -m parksense.jobs.bronze_to_silver sensors 2>&1 | grep -E "malgré tout|lignes en Silver"

title "Accès par rôle : lakehouse"
for case in ps_admin:bronze:oui ps_admin:silver:oui ps_engineer:bronze:non ps_engineer:silver:oui ps_analyst:bronze:non ps_analyst:silver:non; do
  IFS=: read -r user layer expected <<< "$case"
  got=$(job -u "$user" batch bash -c "ls /lake/$layer >/dev/null 2>&1 && echo oui || echo non" 2>/dev/null | tail -1)
  [ "$got" = "$expected" ] || fail "$user / $layer : $got au lieu de $expected"; echo "$user lit $layer : $got"
done

title "Accès par rôle : base de service"
rows serving "SET ROLE ps_serving; CREATE TABLE IF NOT EXISTS gold._acl(i int); CREATE TABLE IF NOT EXISTS silver._acl(i int); CREATE TABLE IF NOT EXISTS restricted._acl(i int)" >/dev/null
for case in ps_analyst:gold:oui ps_analyst:silver:non ps_analyst:restricted:non ps_engineer:gold:oui ps_engineer:silver:oui ps_engineer:restricted:non; do
  IFS=: read -r user schema expected <<< "$case"
  rows serving "SET ROLE $user; SELECT count(*) FROM $schema._acl" >/dev/null 2>&1 && got=oui || got=non
  [ "$got" = "$expected" ] || fail "$user / $schema : $got au lieu de $expected"; echo "$user lit $schema : $got"
done
rows serving "DROP TABLE gold._acl, silver._acl, restricted._acl" >/dev/null

title "Réglages Kafka : rétention de 7 jours"
docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name parking.sensors.raw | grep -o "retention.ms=604800000" | head -1

title "Contrôle de bout en bout"
wait_bronze
job batch python -m parksense.jobs.bronze_to_silver fines 2>&1 | grep "lignes en Silver"
job batch python -m parksense.jobs.check_pipeline 2>&1 | grep -E "^\[" | tee /tmp/check.log
[ "$(grep -c '^\[OK\]' /tmp/check.log)" -ge 11 ] && ! grep -q "CHEC" /tmp/check.log || fail "contrôle de bout en bout"
echo; echo "Tous les scénarios sont validés."
