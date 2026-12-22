"""Fabrique de session Spark et petits utilitaires Delta."""
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

# Droits POSIX par couche : 750 + groupe de la couche. L'analyste n'est que dans lake_gold.
LAYER_GROUPS = {"landing": 2001, "bronze": 2001, "_checkpoints": 2001, "silver": 2002, "gold": 2003}


def ensure_layers(root: str | None = None) -> None:
    from parksense.config import LAKE
    root = root or LAKE
    os.umask(0o027)
    for layer, gid in LAYER_GROUPS.items():
        path = f"{root}/{layer}"
        if not os.path.isdir(path):
            os.makedirs(path)
            try:
                os.chown(path, -1, gid)
                os.chmod(path, 0o2750)   # setgid : les fichiers créés héritent du groupe de la couche
            except PermissionError:
                pass                     # hors conteneur (tests), les groupes n'existent pas


def get_spark(app: str, shuffle: int = 16) -> SparkSession:
    ensure_layers()
    cores = os.getenv("SPARK_CORES", "4")
    return (
        SparkSession.builder.appName(f"parksense-{app}").master(f"local[{cores}]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle))
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.warehouse.dir", "/tmp/warehouse")
        .config("spark.local.dir", "/tmp/spark")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )


def exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def overwrite(df: DataFrame, path: str, partition: str | None = None) -> None:
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    (w.partitionBy(partition) if partition else w).save(path)


def append(df: DataFrame, path: str, partition: str | None = None) -> None:
    w = df.write.format("delta").mode("append")
    (w.partitionBy(partition) if partition else w).save(path)


def upsert(spark: SparkSession, df: DataFrame, path: str, keys: list[str], partition: str | None = None,
           insert_only: bool = False) -> None:
    """MERGE idempotent : rejouer le même lot ne crée ni doublon ni perte."""
    if not exists(spark, path):
        append(df.dropDuplicates(keys), path, partition)
        return
    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    m = DeltaTable.forPath(spark, path).alias("t").merge(df.dropDuplicates(keys).alias("s"), cond)
    if not insert_only:
        m = m.whenMatchedUpdateAll()
    m.whenNotMatchedInsertAll().execute()
