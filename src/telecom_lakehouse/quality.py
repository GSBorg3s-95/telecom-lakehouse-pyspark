"""Framework simples de Data Quality (estilo expectations).

Cada checagem devolve uma linha com o resultado, gravada na tabela Delta
`_dq_results` para auditoria. Falhas em checagens críticas interrompem o pipeline.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class DataQualityError(Exception):
    pass


@dataclass
class Check:
    name: str
    fn: Callable[[DataFrame], int]  # devolve o nº de linhas que violam a regra
    critical: bool = True


def not_null(col: str, critical: bool = True) -> Check:
    return Check(f"not_null({col})", lambda df: df.filter(F.col(col).isNull()).count(), critical)


def unique(*cols: str, critical: bool = True) -> Check:
    def fn(df: DataFrame) -> int:
        return df.groupBy(*cols).count().filter("count > 1").count()

    return Check(f"unique({','.join(cols)})", fn, critical)


def accepted_values(col: str, values: list, critical: bool = True) -> Check:
    return Check(
        f"accepted_values({col})",
        lambda df: df.filter(~F.col(col).isin(values) | F.col(col).isNull()).count(),
        critical,
    )


def in_range(col: str, min_value=None, max_value=None, critical: bool = True) -> Check:
    def fn(df: DataFrame) -> int:
        cond = F.lit(False)
        if min_value is not None:
            cond = cond | (F.col(col) < min_value)
        if max_value is not None:
            cond = cond | (F.col(col) > max_value)
        return df.filter(cond).count()

    return Check(f"in_range({col},{min_value},{max_value})", fn, critical)


def min_rows(n: int = 1) -> Check:
    return Check(f"min_rows({n})", lambda df: 0 if df.limit(n).count() >= n else 1, True)


def relationship(col: str, ref_df: DataFrame, ref_col: str, critical: bool = True) -> Check:
    def fn(df: DataFrame) -> int:
        return df.join(ref_df.select(F.col(ref_col).alias("_ref")), F.col(col) == F.col("_ref"), "left_anti").count()

    return Check(f"relationship({col}->{ref_col})", fn, critical)


@dataclass
class DQReport:
    table: str
    results: list[dict] = field(default_factory=list)

    @property
    def failed_critical(self) -> list[dict]:
        return [r for r in self.results if r["failed_rows"] > 0 and r["critical"]]


def run_checks(
    spark: SparkSession, df: DataFrame, table: str, checks: list[Check], dq_path: str | None = None, batch_id: int = 0
) -> DQReport:
    report = DQReport(table=table)
    now = datetime.now()
    for check in checks:
        failed = int(check.fn(df))
        report.results.append(
            {
                "table_name": table,
                "check_name": check.name,
                "critical": check.critical,
                "failed_rows": failed,
                "status": "PASS" if failed == 0 else ("FAIL" if check.critical else "WARN"),
                "batch_id": batch_id,
                "checked_at": now,
            }
        )
    if dq_path:
        spark.createDataFrame(report.results).write.format("delta").mode("append").save(dq_path)
    for r in report.results:
        print(f"  [DQ] {r['status']:<4} {table}.{r['check_name']} failed_rows={r['failed_rows']}")
    if report.failed_critical:
        raise DataQualityError(f"{table}: {len(report.failed_critical)} checagem(ns) crítica(s) falharam")
    return report
