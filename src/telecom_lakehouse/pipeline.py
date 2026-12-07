"""Orquestrador do pipeline (CLI). Executa as camadas na ordem bronze -> silver -> gold.

Exemplos:
    python -m telecom_lakehouse.pipeline --batch 1
    python -m telecom_lakehouse.pipeline --batch 2 --layers silver,gold
"""

from __future__ import annotations

import argparse
import time

from telecom_lakehouse import bronze, gold, silver
from telecom_lakehouse.config import get_paths
from telecom_lakehouse.spark import get_spark

LAYERS = ("bronze", "silver", "gold")


def run_pipeline(batch: int, layers: tuple[str, ...] = LAYERS, root: str | None = None, spark=None) -> dict:
    spark = spark or get_spark()
    paths = get_paths(root)
    summary = {}
    for layer in LAYERS:
        if layer not in layers:
            continue
        t0 = time.perf_counter()
        print(f"==> {layer.upper()} (lote {batch})")
        if layer == "bronze":
            summary[layer] = bronze.run(spark, paths, batch)
        elif layer == "silver":
            summary[layer] = silver.run(spark, paths, batch)
        else:
            summary[layer] = gold.run(spark, paths)
        print(f"    {layer} concluída em {time.perf_counter() - t0:.1f}s")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=int, required=True)
    parser.add_argument("--layers", default=",".join(LAYERS))
    parser.add_argument("--root", default=None)
    args = parser.parse_args()
    run_pipeline(args.batch, tuple(args.layers.split(",")), args.root)


if __name__ == "__main__":
    main()
