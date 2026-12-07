"""Gerador de dados sintéticos de uma operadora de telecom.

Nenhum dado real é usado. O gerador cria dois lotes (batches) para simular
cargas incrementais e injeta, de propósito, os problemas que aparecem em
produção: duplicidades, MSISDN inválido, nulos, valores negativos, eventos
atrasados (late arriving) e mudanças cadastrais (para o SCD Tipo 2).

Uso:
    python -m telecom_lakehouse.generate_data --customers 5000 --batch 1
    python -m telecom_lakehouse.generate_data --customers 5000 --batch 2
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd

from telecom_lakehouse.config import get_paths

REGIONS = {
    "SP": ["São Paulo", "Campinas", "Santos", "Ribeirão Preto"],
    "RJ": ["Rio de Janeiro", "Niterói", "Petrópolis"],
    "MG": ["Belo Horizonte", "Uberlândia", "Juiz de Fora"],
    "RS": ["Porto Alegre", "Caxias do Sul"],
    "BA": ["Salvador", "Feira de Santana"],
    "PE": ["Recife", "Olinda"],
}
PLANS = [
    {"plan_id": "PRE-BASIC", "plan_name": "Pré Básico", "segment": "PRE", "monthly_fee": 0.0, "data_gb": 2},
    {"plan_id": "PRE-PLUS", "plan_name": "Pré Plus", "segment": "PRE", "monthly_fee": 0.0, "data_gb": 6},
    {"plan_id": "CTRL-15", "plan_name": "Controle 15GB", "segment": "CONTROLE", "monthly_fee": 54.99, "data_gb": 15},
    {"plan_id": "CTRL-25", "plan_name": "Controle 25GB", "segment": "CONTROLE", "monthly_fee": 69.99, "data_gb": 25},
    {"plan_id": "POS-50", "plan_name": "Pós 50GB", "segment": "POS", "monthly_fee": 119.99, "data_gb": 50},
    {"plan_id": "POS-100", "plan_name": "Pós 100GB", "segment": "POS", "monthly_fee": 179.99, "data_gb": 100},
]
CHANNELS = ["app", "loja", "banca", "pix", "cartao"]


def _msisdn(rng: random.Random, uf: str) -> str:
    ddd = {"SP": "11", "RJ": "21", "MG": "31", "RS": "51", "BA": "71", "PE": "81"}[uf]
    return f"55{ddd}9{rng.randint(10_000_000, 99_999_999)}"


def _write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def build_customers(rng: random.Random, n: int) -> list[dict]:
    customers = []
    start = date(2022, 1, 1)
    for i in range(1, n + 1):
        uf = rng.choice(list(REGIONS))
        plan = rng.choices(PLANS, weights=[30, 15, 20, 12, 15, 8])[0]
        customers.append(
            {
                "customer_id": f"C{i:07d}",
                "msisdn": _msisdn(rng, uf),
                "full_name": f"Cliente {i:07d}",
                "uf": uf,
                "city": rng.choice(REGIONS[uf]),
                "plan_id": plan["plan_id"],
                "activation_date": (start + timedelta(days=rng.randint(0, 1000))).isoformat(),
                "status": rng.choices(["ATIVO", "SUSPENSO", "CANCELADO"], weights=[90, 6, 4])[0],
                "updated_at": "2026-10-31T23:00:00",
            }
        )
    return customers


def generate(n_customers: int, batch: int, root: str | None = None, seed: int = 42) -> dict:
    paths = get_paths(root)
    landing = Path(paths.landing)
    rng = random.Random(seed)
    customers = build_customers(rng, n_customers)  # mesma base nos dois lotes (seed fixa)
    rng = random.Random(seed + batch)

    if batch == 1:
        month_start, days = date(2026, 10, 1), 31
        batch_customers = [dict(c) for c in customers]
        # Problemas de qualidade injetados no lote 1
        batch_customers.append(dict(batch_customers[0]))  # duplicata exata
        bad = dict(batch_customers[1], customer_id="C9999998", msisdn="5511ABC")  # MSISDN inválido
        batch_customers.append(bad)
        batch_customers.append(dict(batch_customers[2], customer_id=None))  # chave nula
    else:
        month_start, days = date(2026, 11, 1), 30
        # Lote 2: apenas clientes alterados (CDC) + novos clientes
        changed = rng.sample(customers, k=max(1, n_customers // 10))
        batch_customers = []
        for c in changed:
            c = dict(c)
            if rng.random() < 0.6:  # migração de plano (upgrade/downgrade)
                c["plan_id"] = rng.choice([p["plan_id"] for p in PLANS if p["plan_id"] != c["plan_id"]])
            else:  # mudança de status (cancelamento/suspensão)
                c["status"] = rng.choice(["SUSPENSO", "CANCELADO"])
            c["updated_at"] = "2026-11-30T23:00:00"
            batch_customers.append(c)
        for i in range(n_customers + 1, n_customers + 1 + n_customers // 20):
            uf = rng.choice(list(REGIONS))
            batch_customers.append(
                {
                    "customer_id": f"C{i:07d}",
                    "msisdn": _msisdn(rng, uf),
                    "full_name": f"Cliente {i:07d}",
                    "uf": uf,
                    "city": rng.choice(REGIONS[uf]),
                    "plan_id": rng.choice(PLANS)["plan_id"],
                    "activation_date": (month_start + timedelta(days=rng.randint(0, days - 1))).isoformat(),
                    "status": "ATIVO",
                    "updated_at": "2026-11-30T23:00:00",
                }
            )
        by_id = {c["customer_id"]: c for c in customers}
        by_id.update({c["customer_id"]: c for c in batch_customers})
        customers = list(by_id.values())

    batch_dir = f"batch={batch:03d}"
    _write_csv(landing / "customers" / batch_dir / "customers.csv", batch_customers)

    plans_path = landing / "plans" / batch_dir / "plans.json"
    plans_path.parent.mkdir(parents=True, exist_ok=True)
    plans_path.write_text("\n".join(json.dumps(p, ensure_ascii=False) for p in PLANS), encoding="utf-8")

    # Eventos de uso (bilhetagem)
    events = []
    active = [c for c in customers if c["status"] == "ATIVO"]
    plan_by_id = {p["plan_id"]: p for p in PLANS}
    eid = batch * 10_000_000
    for c in active:
        plan = plan_by_id[c["plan_id"]]
        heavy = rng.random() < 0.15
        n_events = rng.randint(20, 60) if heavy else rng.randint(5, 25)
        for _ in range(n_events):
            eid += 1
            day = month_start + timedelta(days=rng.randint(0, days - 1))
            ts = datetime.combine(day, datetime.min.time()) + timedelta(seconds=rng.randint(0, 86_399))
            etype = rng.choices(["DATA", "VOICE", "SMS"], weights=[70, 22, 8])[0]
            if etype == "DATA":
                qty = round(rng.expovariate(1 / (plan["data_gb"] * 1024 / n_events)), 2)  # MB
            elif etype == "VOICE":
                qty = float(rng.randint(10, 1800))  # segundos
            else:
                qty = 1.0
            events.append(
                {
                    "event_id": f"E{eid}",
                    "msisdn": c["msisdn"],
                    "event_ts": ts.isoformat(),
                    "event_type": etype,
                    "quantity": qty,
                    "cell_id": f"{c['uf']}-{rng.randint(1, 400):04d}",
                    "roaming": rng.random() < 0.02,
                }
            )
    # duplicatas reenviadas pela origem + valores inválidos + evento atrasado do mês anterior
    events += [dict(e) for e in rng.sample(events, k=max(1, len(events) // 200))]
    events.append(dict(events[0], event_id=f"E{eid + 1}", quantity=-5.0))
    if batch == 2:
        late = dict(events[1], event_id=f"E{eid + 2}", event_ts="2026-10-31T22:15:00")
        events.append(late)
    rng.shuffle(events)
    usage_path = landing / "usage_events" / batch_dir / "usage_events.parquet"
    usage_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(events).to_parquet(usage_path, index=False)

    # Recargas (somente pré e controle)
    recharges = []
    rid = batch * 1_000_000
    for c in active:
        if plan_by_id[c["plan_id"]]["segment"] == "POS":
            continue
        for _ in range(rng.choices([0, 1, 2, 3], weights=[15, 45, 30, 10])[0]):
            rid += 1
            day = month_start + timedelta(days=rng.randint(0, days - 1))
            recharges.append(
                {
                    "recharge_id": f"R{rid}",
                    "msisdn": c["msisdn"],
                    "recharge_date": day.strftime("%d/%m/%Y"),  # formato BR vindo do SAS
                    "amount_brl": rng.choice(["15,00", "20,00", "30,00", "40,00", "50,00", "100,00"]),
                    "channel": rng.choice(CHANNELS),
                }
            )
    _write_csv(landing / "recharges" / batch_dir / "recharges.csv", recharges)

    return {
        "batch": batch,
        "customers": len(batch_customers),
        "usage_events": len(events),
        "recharges": len(recharges),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--customers", type=int, default=5000)
    parser.add_argument("--batch", type=int, default=1, choices=[1, 2])
    parser.add_argument("--root", default=None)
    args = parser.parse_args()
    print(generate(args.customers, args.batch, args.root))


if __name__ == "__main__":
    main()
