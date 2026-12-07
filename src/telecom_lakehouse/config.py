"""Configuração central: caminhos das camadas e parâmetros do pipeline.

Localmente tudo vive em ./lakehouse; no Databricks, basta apontar LAKEHOUSE_ROOT
para um Volume do Unity Catalog (ex.: /Volumes/telecom/lakehouse/data).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Paths:
    root: str

    @property
    def landing(self) -> str:
        return f"{self.root}/landing"

    @property
    def bronze(self) -> str:
        return f"{self.root}/bronze"

    @property
    def silver(self) -> str:
        return f"{self.root}/silver"

    @property
    def gold(self) -> str:
        return f"{self.root}/gold"

    @property
    def quarantine(self) -> str:
        return f"{self.root}/quarantine"

    @property
    def dq(self) -> str:
        return f"{self.root}/_dq_results"

    def table(self, layer: str, name: str) -> str:
        return f"{getattr(self, layer)}/{name}"


def get_paths(root: str | None = None) -> Paths:
    root = root or os.getenv("LAKEHOUSE_ROOT") or str(Path.cwd() / "lakehouse")
    return Paths(root=root.rstrip("/"))


# Fontes simuladas, espelhando o cenário real de telecom:
# CRM (SQL Server), bilhetagem/uso (Teradata), recargas (SAS/arquivos) e catálogo de planos.
SOURCES = {
    "customers": {"format": "csv", "description": "Cadastro de clientes exportado do CRM (SQL Server)"},
    "plans": {"format": "json", "description": "Catálogo de planos (API interna)"},
    "usage_events": {"format": "parquet", "description": "Eventos de uso: dados, voz e SMS (Teradata)"},
    "recharges": {"format": "csv", "description": "Recargas pré-pago (extração SAS)"},
}
