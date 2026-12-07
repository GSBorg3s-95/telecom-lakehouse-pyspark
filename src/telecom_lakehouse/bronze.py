"""Camada Bronze: ingestão bruta e imutável das fontes, com metadados de linhagem.

- Tudo é lido como chegou (CSV como string) para nunca perder dado na entrada.
- Colunas técnicas: _batch_id, _source_file, _ingested_at.
- Idempotente: reprocessar o mesmo lote substitui apenas aquela partição (replaceWhere).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from telecom_lakehouse.config import SOURCES, Paths


def read_landing(spark: SparkSession, paths: Paths, source: str, batch: int) -> DataFrame:
    fmt = SOURCES[source]["format"]
    path = f"{paths.landing}/{source}/batch={batch:03d}"
    reader = spark.read
    if fmt == "csv":
        reader = reader.option("header", True).option("inferSchema", False).option("encoding", "UTF-8")
    return reader.format(fmt).load(path)


def ingest_source(spark: SparkSession, paths: Paths, source: str, batch: int) -> int:
    df = (
        read_landing(spark, paths, source, batch)
        .withColumn("_batch_id", F.lit(batch))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_id = {batch}")
        .option("mergeSchema", "true")
        .partitionBy("_batch_id")
        .save(paths.table("bronze", source))
    )
    return df.count()


def run(spark: SparkSession, paths: Paths, batch: int) -> dict:
    counts = {}
    for source in SOURCES:
        counts[source] = ingest_source(spark, paths, source, batch)
        print(f"  [bronze] {source}: {counts[source]} linhas (lote {batch})")
    return counts
