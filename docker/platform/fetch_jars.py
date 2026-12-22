"""Télécharge les connecteurs Spark depuis Maven Central (versions alignées sur pyspark 3.5.5 / Scala 2.12)."""
import os
import urllib.request

import pyspark

MAVEN = "https://repo1.maven.org/maven2"
JARS = [
    "io/delta/delta-spark_2.12/3.3.1/delta-spark_2.12-3.3.1.jar",
    "io/delta/delta-storage/3.3.1/delta-storage-3.3.1.jar",
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar",
]
target = os.path.join(os.path.dirname(pyspark.__file__), "jars")
for jar in JARS:
    urllib.request.urlretrieve(f"{MAVEN}/{jar}", os.path.join(target, os.path.basename(jar)))
    print("ok", os.path.basename(jar))
