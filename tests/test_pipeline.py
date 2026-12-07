from pyspark.sql import functions as F

from telecom_lakehouse.pipeline import run_pipeline
from tests.conftest import read


def test_bronze_keeps_lineage_columns(spark, lakehouse):
    df = read(spark, lakehouse, "bronze", "usage_events")
    assert {"_batch_id", "_source_file", "_ingested_at"} <= set(df.columns)
    assert sorted(r[0] for r in df.select("_batch_id").distinct().collect()) == [1, 2]


def test_invalid_customers_go_to_quarantine(spark, lakehouse):
    q = read(spark, lakehouse, "quarantine", "customers")
    reasons = {r[0] for r in q.select("_dq_reason").collect()}
    assert "msisdn_invalido" in reasons
    assert "customer_id_nulo" in reasons
    dim = read(spark, lakehouse, "silver", "dim_customer_scd2")
    assert dim.filter(F.col("customer_id") == "C9999998").count() == 0


def test_scd2_has_exactly_one_current_version_per_customer(spark, lakehouse):
    dim = read(spark, lakehouse, "silver", "dim_customer_scd2")
    per_customer = dim.groupBy("customer_id").agg(F.sum(F.col("is_current").cast("int")).alias("n"))
    assert per_customer.filter("n != 1").count() == 0


def test_scd2_closes_previous_version(spark, lakehouse):
    dim = read(spark, lakehouse, "silver", "dim_customer_scd2")
    history = dim.filter(~F.col("is_current"))
    assert history.count() > 0, "o lote 2 deveria gerar novas versões"
    assert history.filter(F.col("valid_to").isNull()).count() == 0
    assert dim.filter(F.col("valid_to") <= F.col("valid_from")).count() == 0


def test_usage_events_are_deduplicated(spark, lakehouse):
    usage = read(spark, lakehouse, "silver", "usage_events")
    assert usage.count() == usage.select("event_id").distinct().count()
    assert usage.filter(F.col("quantity") < 0).count() == 0


def test_late_arriving_event_lands_in_original_month(spark, lakehouse):
    late = read(spark, lakehouse, "silver", "usage_events").filter(
        (F.col("_batch_id") == 2) & (F.col("event_month") == "2026-10")
    )
    assert late.count() == 1


def test_recharge_amount_parsed_from_brazilian_format(spark, lakehouse):
    rech = read(spark, lakehouse, "silver", "recharges")
    assert dict(rech.dtypes)["amount_brl"] == "decimal(10,2)"
    values = {float(r[0]) for r in rech.select("amount_brl").distinct().collect()}
    assert values <= {15.0, 20.0, 30.0, 40.0, 50.0, 100.0}


def test_gold_point_in_time_join_uses_plan_of_the_month(spark, lakehouse):
    dim = read(spark, lakehouse, "silver", "dim_customer_scd2")
    fct = read(spark, lakehouse, "gold", "fct_customer_monthly")
    migrated = (
        dim.groupBy("customer_id").agg(F.countDistinct("plan_id").alias("n")).filter("n > 1").select("customer_id")
    )
    rows = fct.join(migrated, "customer_id").groupBy("customer_id").agg(F.countDistinct("plan_id").alias("n"))
    # clientes que migraram de plano e consumiram nos dois meses aparecem com planos diferentes por mês
    assert rows.filter("n = 2").count() > 0


def test_gold_kpis_are_consistent(spark, lakehouse):
    fct = read(spark, lakehouse, "gold", "fct_customer_monthly")
    kpi = read(spark, lakehouse, "gold", "kpi_monthly_plan_uf")
    assert fct.groupBy("customer_id", "month").count().filter("count > 1").count() == 0
    total_fct = fct.agg(F.sum("revenue_brl")).first()[0]
    total_kpi = kpi.agg(F.sum("revenue_brl")).first()[0]
    assert total_fct == total_kpi


def test_pipeline_is_idempotent(spark, lakehouse):
    before = {
        "usage": read(spark, lakehouse, "silver", "usage_events").count(),
        "dim": read(spark, lakehouse, "silver", "dim_customer_scd2").count(),
        "fct": read(spark, lakehouse, "gold", "fct_customer_monthly").count(),
    }
    run_pipeline(2, root=lakehouse.root, spark=spark)
    after = {
        "usage": read(spark, lakehouse, "silver", "usage_events").count(),
        "dim": read(spark, lakehouse, "silver", "dim_customer_scd2").count(),
        "fct": read(spark, lakehouse, "gold", "fct_customer_monthly").count(),
    }
    assert before == after
