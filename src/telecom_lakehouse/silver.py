"""Camada Silver: dados limpos, tipados, deduplicados e conformados.

Destaques técnicos:
- Validação com quarentena: linhas inválidas não somem, vão para /quarantine com o motivo.
- Deduplicação determinística (row_number pela ingestão mais recente).
- MERGE (upsert) idempotente em Delta Lake para fatos (eventos de uso e recargas),
  o que trata reenvios e eventos atrasados sem duplicar.
- Dimensão de clientes em SCD Tipo 2 (histórico de plano/status/região com
  valid_from / valid_to / is_current).
"""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from telecom_lakehouse import quality as dq
from telecom_lakehouse.config import Paths

MSISDN_REGEX = r"^55[1-9][0-9]9[0-9]{8}$"
SCD2_TRACKED = ["msisdn", "full_name", "uf", "city", "plan_id", "status"]


def _bronze(spark: SparkSession, paths: Paths, source: str, batch: int) -> DataFrame:
    return spark.read.format("delta").load(paths.table("bronze", source)).filter(F.col("_batch_id") == batch)


def _split_valid(df: DataFrame, rules: dict[str, F.Column]) -> tuple[DataFrame, DataFrame]:
    """Aplica regras {motivo: condição_de_erro}. Devolve (válidas, inválidas com _dq_reason)."""
    reason = F.concat_ws(";", *[F.when(cond, F.lit(name)) for name, cond in rules.items()])
    tagged = df.withColumn("_dq_reason", reason)
    valid = tagged.filter(F.col("_dq_reason") == "").drop("_dq_reason")
    invalid = tagged.filter(F.col("_dq_reason") != "")
    return valid, invalid


def _quarantine(invalid: DataFrame, paths: Paths, table: str, batch: int) -> int:
    n = invalid.count()
    (
        invalid.withColumn("_quarantined_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_id = {batch}")
        .option("mergeSchema", "true")
        .save(paths.table("quarantine", table))
    )
    if n:
        print(f"  [silver] {table}: {n} linha(s) em quarentena")
    return n


def _latest(df: DataFrame, key: str, order_cols: list[str]) -> DataFrame:
    w = Window.partitionBy(key).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _merge_insert_only(spark: SparkSession, df: DataFrame, path: str, key: str, partition_by: str | None = None):
    if not DeltaTable.isDeltaTable(spark, path):
        writer = df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(path)
        return
    (
        DeltaTable.forPath(spark, path)
        .alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition="s._ingested_at > t._ingested_at")
        .whenNotMatchedInsertAll()
        .execute()
    )


# --------------------------------------------------------------------------- planos
def build_plans(spark: SparkSession, paths: Paths, batch: int) -> DataFrame:
    df = _bronze(spark, paths, "plans", batch).select(
        F.col("plan_id").cast("string"),
        F.col("plan_name").cast("string"),
        F.col("segment").cast("string"),
        F.col("monthly_fee").cast("decimal(10,2)"),
        F.col("data_gb").cast("int").alias("data_allowance_gb"),
    )
    dq.run_checks(
        spark,
        df,
        "silver.plans",
        [
            dq.min_rows(1),
            dq.not_null("plan_id"),
            dq.unique("plan_id"),
            dq.accepted_values("segment", ["PRE", "CONTROLE", "POS"]),
        ],
        paths.dq,
        batch,
    )
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(paths.table("silver", "plans"))
    return df


# --------------------------------------------------------------------------- clientes (SCD2)
def build_customers_scd2(spark: SparkSession, paths: Paths, batch: int) -> dict:
    raw = _bronze(spark, paths, "customers", batch).select(
        F.trim("customer_id").alias("customer_id"),
        F.regexp_replace("msisdn", r"\D", "").alias("msisdn_digits"),
        F.col("msisdn"),
        F.initcap(F.trim("full_name")).alias("full_name"),
        F.upper(F.trim("uf")).alias("uf"),
        F.trim("city").alias("city"),
        F.upper(F.trim("plan_id")).alias("plan_id"),
        F.upper(F.trim("status")).alias("status"),
        F.to_date("activation_date").alias("activation_date"),
        F.to_timestamp("updated_at").alias("updated_at"),
        "_batch_id",
        "_ingested_at",
    )
    plans = spark.read.format("delta").load(paths.table("silver", "plans")).select("plan_id")
    raw = raw.join(plans.withColumn("_plan_ok", F.lit(True)), "plan_id", "left")
    valid, invalid = _split_valid(
        raw,
        {
            "customer_id_nulo": F.col("customer_id").isNull(),
            "msisdn_invalido": ~F.col("msisdn").rlike(MSISDN_REGEX) | F.col("msisdn").isNull(),
            "plano_inexistente": F.col("_plan_ok").isNull(),
            "status_invalido": ~F.col("status").isin("ATIVO", "SUSPENSO", "CANCELADO"),
        },
    )
    n_bad = _quarantine(invalid.drop("_plan_ok"), paths, "customers", batch)

    incoming = _latest(
        valid.drop("_plan_ok", "msisdn_digits"), "customer_id", ["updated_at", "_ingested_at"]
    ).withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("")) for c in SCD2_TRACKED]), 256))
    dq.run_checks(
        spark,
        incoming,
        "silver.customers(incoming)",
        [dq.not_null("customer_id"), dq.unique("customer_id"), dq.unique("msisdn")],
        paths.dq,
        batch,
    )

    path = paths.table("silver", "dim_customer_scd2")
    cols = ["customer_id", *SCD2_TRACKED, "activation_date", "row_hash"]

    if not DeltaTable.isDeltaTable(spark, path):
        first = incoming.select(
            *cols,
            F.col("activation_date").cast("timestamp").alias("valid_from"),
            F.lit(None).cast("timestamp").alias("valid_to"),
            F.lit(True).alias("is_current"),
            F.lit(batch).alias("_batch_id"),
        )
        first.write.format("delta").mode("overwrite").save(path)
        print(f"  [silver] dim_customer_scd2: carga inicial com {first.count()} clientes")
        return {"loaded": first.count(), "quarantined": n_bad}

    target = DeltaTable.forPath(spark, path)
    current = target.toDF().filter("is_current").select("customer_id", F.col("row_hash").alias("_cur_hash"))
    changed = (
        incoming.join(current, "customer_id").filter(F.col("row_hash") != F.col("_cur_hash")).drop("_cur_hash").cache()
    )
    n_changed = changed.count()  # contar ANTES do merge (o DataFrame é lazy)
    # Técnica do "staged updates": a mesma mudança entra duas vezes,
    # uma para fechar a versão atual (merge_key = id) e outra para inserir a nova (merge_key = null).
    staged = (
        incoming.withColumn("merge_key", F.col("customer_id"))
        .withColumn("_is_change", F.lit(False))
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string")).withColumn("_is_change", F.lit(True)))
    )
    insert_values = {c: f"s.{c}" for c in cols}
    insert_values.update(
        {
            "valid_from": "CASE WHEN s._is_change THEN s.updated_at ELSE CAST(s.activation_date AS TIMESTAMP) END",
            "valid_to": "CAST(NULL AS TIMESTAMP)",
            "is_current": "true",
            "_batch_id": str(batch),
        }
    )
    (
        target.alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash",
            set={"is_current": "false", "valid_to": "s.updated_at"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    changed.unpersist()
    print(f"  [silver] dim_customer_scd2: {n_changed} cliente(s) com nova versão (SCD2)")
    return {"changed": n_changed, "quarantined": n_bad}


# --------------------------------------------------------------------------- eventos de uso
def build_usage_events(spark: SparkSession, paths: Paths, batch: int) -> dict:
    raw = _bronze(spark, paths, "usage_events", batch).select(
        F.col("event_id").cast("string"),
        F.col("msisdn").cast("string"),
        F.to_timestamp("event_ts").alias("event_ts"),
        F.upper("event_type").alias("event_type"),
        F.col("quantity").cast("double"),
        F.col("cell_id").cast("string"),
        F.col("roaming").cast("boolean"),
        "_batch_id",
        "_ingested_at",
    )
    valid, invalid = _split_valid(
        raw,
        {
            "event_id_nulo": F.col("event_id").isNull(),
            "msisdn_invalido": ~F.col("msisdn").rlike(MSISDN_REGEX) | F.col("msisdn").isNull(),
            "timestamp_invalido": F.col("event_ts").isNull(),
            "tipo_invalido": ~F.col("event_type").isin("DATA", "VOICE", "SMS"),
            "quantidade_negativa": F.col("quantity") < 0,
        },
    )
    n_bad = _quarantine(invalid, paths, "usage_events", batch)
    events = _latest(valid, "event_id", ["_ingested_at"]).withColumn(
        "event_month", F.date_format("event_ts", "yyyy-MM")
    )
    n_dupes = valid.count() - events.count()
    dq.run_checks(
        spark,
        events,
        "silver.usage_events(incoming)",
        [dq.min_rows(1), dq.unique("event_id"), dq.in_range("quantity", 0, None)],
        paths.dq,
        batch,
    )
    _merge_insert_only(spark, events, paths.table("silver", "usage_events"), "event_id", partition_by="event_month")
    print(f"  [silver] usage_events: {events.count()} eventos, {n_dupes} duplicata(s) removida(s)")
    return {"events": events.count(), "duplicates": n_dupes, "quarantined": n_bad}


# --------------------------------------------------------------------------- recargas
def build_recharges(spark: SparkSession, paths: Paths, batch: int) -> dict:
    raw = _bronze(spark, paths, "recharges", batch).select(
        F.trim("recharge_id").alias("recharge_id"),
        F.trim("msisdn").alias("msisdn"),
        F.to_date("recharge_date", "dd/MM/yyyy").alias("recharge_date"),
        F.regexp_replace(F.regexp_replace("amount_brl", r"\.", ""), ",", ".").cast("decimal(10,2)").alias("amount_brl"),
        F.lower(F.trim("channel")).alias("channel"),
        "_batch_id",
        "_ingested_at",
    )
    valid, invalid = _split_valid(
        raw,
        {
            "recharge_id_nulo": F.col("recharge_id").isNull(),
            "data_invalida": F.col("recharge_date").isNull(),
            "valor_invalido": F.col("amount_brl").isNull() | (F.col("amount_brl") <= 0),
        },
    )
    n_bad = _quarantine(invalid, paths, "recharges", batch)
    rech = _latest(valid, "recharge_id", ["_ingested_at"])
    dq.run_checks(
        spark,
        rech,
        "silver.recharges(incoming)",
        [dq.unique("recharge_id"), dq.accepted_values("channel", ["app", "loja", "banca", "pix", "cartao"])],
        paths.dq,
        batch,
    )
    _merge_insert_only(spark, rech, paths.table("silver", "recharges"), "recharge_id")
    return {"recharges": rech.count(), "quarantined": n_bad}


def run(spark: SparkSession, paths: Paths, batch: int) -> dict:
    return {
        "plans": build_plans(spark, paths, batch).count(),
        "customers": build_customers_scd2(spark, paths, batch),
        "usage_events": build_usage_events(spark, paths, batch),
        "recharges": build_recharges(spark, paths, batch),
    }
