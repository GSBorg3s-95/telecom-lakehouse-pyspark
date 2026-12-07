import pytest

from telecom_lakehouse import quality as dq


def test_checks_pass_on_clean_data(spark):
    df = spark.createDataFrame([(1, "A", 10.0), (2, "B", 5.0)], ["id", "cat", "v"])
    report = dq.run_checks(
        spark,
        df,
        "t",
        [
            dq.unique("id"),
            dq.not_null("cat"),
            dq.accepted_values("cat", ["A", "B"]),
            dq.in_range("v", 0, 100),
            dq.min_rows(2),
        ],
    )
    assert all(r["status"] == "PASS" for r in report.results)


def test_critical_failure_raises(spark):
    df = spark.createDataFrame([(1, "A"), (1, None)], ["id", "cat"])
    with pytest.raises(dq.DataQualityError):
        dq.run_checks(spark, df, "t", [dq.unique("id"), dq.not_null("cat")])


def test_non_critical_failure_only_warns(spark):
    df = spark.createDataFrame([(1, "Z")], ["id", "cat"])
    report = dq.run_checks(spark, df, "t", [dq.accepted_values("cat", ["A"], critical=False)])
    assert report.results[0]["status"] == "WARN"
