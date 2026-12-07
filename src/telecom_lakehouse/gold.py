"""Camada Gold: modelos analíticos prontos para BI (Power BI / Databricks SQL).

- fct_customer_monthly: consumo e receita por cliente/mês, com join point-in-time
  na dimensão SCD2 (o cliente aparece com o plano que tinha NAQUELE mês).
- kpi_monthly_plan_uf: KPIs de negócio (base ativa, ARPU, consumo médio, % heavy users,
  % da franquia consumida) por mês, plano e UF.
- churn_risk: features + score de risco de churn por regras (base para modelo preditivo).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from telecom_lakehouse import quality as dq
from telecom_lakehouse.config import Paths


def _read(spark: SparkSession, paths: Paths, layer: str, name: str) -> DataFrame:
    return spark.read.format("delta").load(paths.table(layer, name))


def _write(df: DataFrame, paths: Paths, name: str, partition_by: str | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(paths.table("gold", name))


def build_fct_customer_monthly(spark: SparkSession, paths: Paths) -> DataFrame:
    usage = (
        _read(spark, paths, "silver", "usage_events")
        .groupBy("msisdn", F.col("event_month").alias("month"))
        .agg(
            F.round(F.sum(F.when(F.col("event_type") == "DATA", F.col("quantity"))) / 1024, 3).alias("data_gb"),
            F.round(F.sum(F.when(F.col("event_type") == "VOICE", F.col("quantity"))) / 60, 1).alias("voice_min"),
            F.sum(F.when(F.col("event_type") == "SMS", F.col("quantity"))).cast("int").alias("sms_count"),
            F.count("*").alias("events"),
            F.countDistinct(F.to_date("event_ts")).alias("active_days"),
            F.max("event_ts").alias("last_event_ts"),
            F.max(F.col("roaming").cast("int")).cast("boolean").alias("used_roaming"),
        )
    )
    recharges = (
        _read(spark, paths, "silver", "recharges")
        .groupBy("msisdn", F.date_format("recharge_date", "yyyy-MM").alias("month"))
        .agg(F.sum("amount_brl").alias("recharge_brl"), F.count("*").alias("recharge_count"))
    )
    activity = usage.join(recharges, ["msisdn", "month"], "full")
    activity = activity.withColumn(
        "month_end", F.expr("to_timestamp(concat(last_day(to_date(concat(month, '-01'))), ' 23:59:59'))")
    )

    dim = _read(spark, paths, "silver", "dim_customer_scd2")
    plans = _read(spark, paths, "silver", "plans")
    # Join point-in-time: versão do cliente válida no fim do mês
    pit = activity.alias("a").join(
        dim.alias("d"),
        (F.col("a.msisdn") == F.col("d.msisdn"))
        & (F.col("d.valid_from") <= F.col("a.month_end"))
        & (F.col("d.valid_to").isNull() | (F.col("d.valid_to") > F.col("a.month_end"))),
        "inner",
    )
    fct = (
        pit.join(plans.alias("p"), F.col("d.plan_id") == F.col("p.plan_id"))
        .select(
            "a.month",
            "d.customer_id",
            "a.msisdn",
            "d.uf",
            "d.city",
            "d.plan_id",
            "p.segment",
            F.col("d.status").alias("status_at_month_end"),
            F.coalesce("a.data_gb", F.lit(0.0)).alias("data_gb"),
            F.coalesce("a.voice_min", F.lit(0.0)).alias("voice_min"),
            F.coalesce("a.sms_count", F.lit(0)).alias("sms_count"),
            F.coalesce("a.events", F.lit(0)).alias("events"),
            F.coalesce("a.active_days", F.lit(0)).alias("active_days"),
            "a.last_event_ts",
            F.coalesce("a.used_roaming", F.lit(False)).alias("used_roaming"),
            F.coalesce("a.recharge_brl", F.lit(0)).cast("decimal(12,2)").alias("recharge_brl"),
            F.coalesce("a.recharge_count", F.lit(0)).alias("recharge_count"),
            "p.monthly_fee",
            "p.data_allowance_gb",
        )
        .withColumn(
            "revenue_brl",
            (F.when(F.col("segment") == "PRE", F.lit(0)).otherwise(F.col("monthly_fee")) + F.col("recharge_brl")).cast(
                "decimal(12,2)"
            ),
        )
        .withColumn("allowance_used_pct", F.round(F.col("data_gb") / F.col("data_allowance_gb") * 100, 1))
        .withColumn("is_heavy_user", F.col("allowance_used_pct") >= 80)
    )
    dq.run_checks(
        spark,
        fct,
        "gold.fct_customer_monthly",
        [
            dq.min_rows(1),
            dq.unique("customer_id", "month"),
            dq.not_null("plan_id"),
            dq.in_range("revenue_brl", 0, None),
        ],
        paths.dq,
    )
    _write(fct, paths, "fct_customer_monthly", partition_by="month")
    return fct


def build_kpi_monthly(spark: SparkSession, paths: Paths) -> DataFrame:
    fct = _read(spark, paths, "gold", "fct_customer_monthly")
    kpi = fct.groupBy("month", "segment", "plan_id", "uf").agg(
        F.countDistinct("customer_id").alias("active_customers"),
        F.sum("revenue_brl").cast("decimal(14,2)").alias("revenue_brl"),
        F.round(F.avg("revenue_brl"), 2).alias("arpu_brl"),
        F.round(F.avg("data_gb"), 2).alias("avg_data_gb"),
        F.round(F.avg("voice_min"), 1).alias("avg_voice_min"),
        F.round(F.avg("allowance_used_pct"), 1).alias("avg_allowance_used_pct"),
        F.round(F.avg(F.col("is_heavy_user").cast("int")) * 100, 1).alias("heavy_users_pct"),
    )
    _write(kpi, paths, "kpi_monthly_plan_uf")
    return kpi


def build_churn_risk(spark: SparkSession, paths: Paths) -> DataFrame:
    fct = _read(spark, paths, "gold", "fct_customer_monthly")
    w = Window.partitionBy("customer_id").orderBy("month")
    feats = (
        fct.withColumn("prev_data_gb", F.lag("data_gb").over(w))
        .withColumn("prev_revenue_brl", F.lag("revenue_brl").over(w))
        .withColumn("prev_active_days", F.lag("active_days").over(w))
    )
    last_month = fct.agg(F.max("month")).first()[0]
    dim_now = (
        _read(spark, paths, "silver", "dim_customer_scd2")
        .filter("is_current")
        .select("customer_id", F.col("status").alias("current_status"), F.col("plan_id").alias("current_plan_id"))
    )
    plan_changes = (
        _read(spark, paths, "silver", "dim_customer_scd2")
        .groupBy("customer_id")
        .agg((F.countDistinct("plan_id") - 1).alias("plan_changes"))
    )
    cur = feats.filter(F.col("month") == last_month).join(dim_now, "customer_id").join(plan_changes, "customer_id")
    data_drop = F.when(F.col("prev_data_gb") > 0, 1 - F.col("data_gb") / F.col("prev_data_gb"))
    score = (
        F.when(F.col("current_status") == "SUSPENSO", 40).otherwise(0)
        + F.when(data_drop >= 0.5, 25).when(data_drop >= 0.25, 10).otherwise(0)
        + F.when(F.col("active_days") <= 5, 15).otherwise(0)
        + F.when((F.col("segment") != "POS") & (F.col("recharge_count") == 0), 15).otherwise(0)
        + F.when(F.col("allowance_used_pct") < 20, 5).otherwise(0)
    )
    churn = (
        cur.filter(F.col("current_status") != "CANCELADO")
        .withColumn("data_drop_pct", F.round(data_drop * 100, 1))
        .withColumn("risk_score", F.least(score, F.lit(100)))
        .withColumn(
            "risk_band",
            F.when(F.col("risk_score") >= 50, "ALTO").when(F.col("risk_score") >= 25, "MEDIO").otherwise("BAIXO"),
        )
        .select(
            "month",
            "customer_id",
            "msisdn",
            "uf",
            "current_plan_id",
            "segment",
            "current_status",
            "data_gb",
            "prev_data_gb",
            "data_drop_pct",
            "active_days",
            "recharge_count",
            "revenue_brl",
            "plan_changes",
            "risk_score",
            "risk_band",
        )
    )
    dq.run_checks(
        spark,
        churn,
        "gold.churn_risk",
        [
            dq.unique("customer_id"),
            dq.in_range("risk_score", 0, 100),
            dq.accepted_values("risk_band", ["ALTO", "MEDIO", "BAIXO"]),
        ],
        paths.dq,
    )
    _write(churn, paths, "churn_risk")
    return churn


def run(spark: SparkSession, paths: Paths) -> dict:
    fct = build_fct_customer_monthly(spark, paths)
    kpi = build_kpi_monthly(spark, paths)
    churn = build_churn_risk(spark, paths)
    out = {"fct_customer_monthly": fct.count(), "kpi_monthly_plan_uf": kpi.count(), "churn_risk": churn.count()}
    for k, v in out.items():
        print(f"  [gold] {k}: {v} linhas")
    return out
