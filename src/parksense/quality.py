"""Contrôles qualité à l'entrée de Silver.

Chaque règle est définie UNE fois et sert deux fois :
  - son prédicat SQL trie les lignes : valides -> Silver, rejetées -> quarantaine avec les motifs ;
  - son expectation Great Expectations juge le lot entier et alimente le rapport HTML.
Un lot dont plus de 5 % des lignes violent une règle est refusé en bloc : la source est cassée, pas la donnée.
Seule exception, les doublons : relancer un rejeu en produit beaucoup sans que rien soit cassé. Ils sont comptés dans
le rapport et mis en quarantaine un par un, mais ne bloquent pas le lot.
"""
import os
from dataclasses import dataclass, replace
from datetime import datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from parksense.config import BBOX, table

TOLERANCE = 0.95
CLOCK_SKEW_S = 300               # 5 min d'avance tolérées entre l'horloge de la source et la nôtre
DOCS_ROOT = table("silver", "_quality_docs")


class QualityGateError(RuntimeError):
    """Le lot est refusé : rien n'est écrit en Silver."""


@dataclass(frozen=True)
class Rule:
    name: str
    predicate: str               # vrai = ligne conforme ; NULL compte comme un rejet
    expectation: str
    kwargs: tuple
    tolerance: float = TOLERANCE # part minimale de lignes conformes pour accepter le lot

    def gx(self):
        os.environ["GX_ANALYTICS_ENABLED"] = "false"
        import great_expectations.expectations as gxe
        return getattr(gxe, self.expectation)(**dict(self.kwargs), mostly=self.tolerance)


def between(name: str, column: str, low, high) -> Rule:
    k = {"column": column} | ({"min_value": low} if low is not None else {}) | ({"max_value": high} if high is not None else {})
    pred = " AND ".join(p for p in (f"{column} >= {low}" if low is not None else "",
                                    f"{column} <= {high}" if high is not None else "") if p)
    return Rule(name, pred, "ExpectColumnValuesToBeBetween", tuple(k.items()))


def in_set(name: str, column: str, values: tuple) -> Rule:
    sql = ", ".join(f"'{v}'" if isinstance(v, str) else str(v).lower() for v in values)
    return Rule(name, f"{column} IN ({sql})", "ExpectColumnValuesToBeInSet", (("column", column), ("value_set", list(values))))


def not_null(name: str, column: str) -> Rule:
    return Rule(name, f"{column} IS NOT NULL", "ExpectColumnValuesToNotBeNull", (("column", column),))


def unique(columns: tuple) -> Rule:
    """`_rank` numérote les lignes de même clé : 1 = originale, 2 et plus = doublons.

    ExpectCompoundColumnsToBeUnique ferait le même contrôle, mais en retriant tout le lot une seconde fois.
    """
    return replace(in_set("doublon", "_rank", (1,)), tolerance=0.0)


SENSOR_RULES = [
    not_null("horodatage_absent", "observed_at"),
    in_set("status_invalide", "status", ("Present", "Unoccupied")),
    between("latitude_hors_perimetre", "lat", *BBOX["lat"]),
    between("longitude_hors_perimetre", "lon", *BBOX["lon"]),
    between("horodatage_futur", "ingestion_delay_s", -CLOCK_SKEW_S, None),
    in_set("place_inconnue", "is_known_bay", (True,)),
    unique(("kerbside_id", "observed_at")),
]
FINE_RULES = [
    not_null("plaque_absente", "plate_hash"),
    between("montant_non_positif", "amount_aud", 0.01, None),
    between("horodatage_futur", "ingestion_delay_s", -CLOCK_SKEW_S, None),
    in_set("place_inconnue", "is_known_bay", (True,)),
]


def tag(df: DataFrame, rules: list[Rule], keys: list[str] | None = None) -> DataFrame:
    """Ajoute `reject_reasons`, la liste des règles violées (vide = ligne valide)."""
    if keys:
        df = df.withColumn("_rank", F.row_number().over(Window.partitionBy(*keys).orderBy(F.col("_ingested_at"))))
    checks = [F.when(~F.coalesce(F.expr(r.predicate), F.lit(False)), F.lit(r.name)) for r in rules]
    return df.withColumn("reject_reasons", F.array_compact(F.array(*checks)))


def validate(df: DataFrame, rules: list[Rule], suite: str, batch: str) -> dict:
    """Exécute la suite Great Expectations sur le lot et met à jour le rapport HTML (Data Docs)."""
    os.environ["GX_ANALYTICS_ENABLED"] = "false"          # aucune télémétrie vers l'extérieur ; à fixer avant l'import
    import great_expectations as gx
    os.makedirs(DOCS_ROOT, exist_ok=True)
    ctx = gx.get_context(mode="file", project_root_dir=DOCS_ROOT)
    ctx.variables.progress_bars = {"globally": False}
    ds = ctx.data_sources.add_or_update_spark(name="silver_gate")
    definition = ds.add_dataframe_asset(name=suite).add_batch_definition_whole_dataframe("lot")
    s = ctx.suites.add_or_update(gx.ExpectationSuite(name=suite, expectations=[r.gx() for r in rules]))
    vd = ctx.validation_definitions.add_or_update(gx.ValidationDefinition(name=suite, data=definition, suite=s))
    result = vd.run(batch_parameters={"dataframe": df}, run_id=gx.RunIdentifier(
        run_name=batch, run_time=datetime.now(timezone.utc)), result_format="SUMMARY")
    ctx.build_data_docs()
    failed = [r.expectation_config.type + str(r.expectation_config.kwargs.get("column", ""))
              for r in result.results if not r.success]
    return {"success": bool(result.success), "failed": failed}
