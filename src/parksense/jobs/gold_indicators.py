"""Silver -> indicateurs Gold du tableau de bord. À lancer après `gold_occupation --team`.

    python -m parksense.jobs.gold_indicators
"""
import json
from pathlib import Path

from parksense import indicators as ind
from parksense import spark as sp
from parksense.config import HISTORY_STEP, LAKE, table
from parksense.retention import write_gold


def history_step() -> int:
    """Pas réel de l'historique généré : .env a pu changer depuis."""
    manifest = Path(LAKE) / "landing" / "sensors_history" / "_manifest.json"
    return json.loads(manifest.read_text())["step_minutes"] if manifest.exists() else HISTORY_STEP


def main() -> None:
    spark = sp.get_spark("gold-indicators", shuffle=64)
    step = history_step()
    sensors = ind.reconcile(sp.read(spark, table("silver", "sensors")))
    write_gold(spark, ind.occupancy_by_restriction(sensors, step), "occupancy_restriction", "month_start")
    write_gold(spark, ind.saturation_by_day(sensors, step), "saturation_day", "local_date")
    write_gold(spark, ind.stays_by_street(sensors), "street_day", "local_date")
    if sp.exists(spark, table("silver", "fines")):
        write_gold(spark, ind.fines_by_zone_hour(sp.read(spark, table("silver", "fines"))), "fines_zone_hour", "month_start")
    for name in ("occupancy_restriction", "saturation_day", "street_day", "fines_zone_hour"):
        if sp.exists(spark, table("gold", name)):
            print(f"  {name:22s} {sp.read(spark, table('gold', name)).count():>9,} lignes")
    spark.stop()


if __name__ == "__main__":
    main()
