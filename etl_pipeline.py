"""Pipeline reproduzível de logística: Bronze → Silver → Gold."""
from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Callable

import numpy as np
import pandas as pd
import polars as pl

BASE_DIR = Path(__file__).resolve().parent
REQUIRED = ["order_id", "created_at", "delivered_at", "status", "carrier", "region", "weight_kg", "freight_cost", "sla_days", "customer_id"]
STATUSES = ["Entregue", "Em Trânsito", "Pendente", "Cancelado", "Atrasado"]
REGIONS = ["Nordeste", "Sudeste", "Sul", "Norte", "Centro-Oeste"]
DEMO_AS_OF = "2026-07-01T00:00:00Z"
log = logging.getLogger(__name__)


def parse_as_of(value: str | None) -> pd.Timestamp:
    result = pd.Timestamp(value) if value else pd.Timestamp.now(tz="UTC")
    if pd.isna(result):
        raise ValueError("Instante de referência inválido")
    return result.tz_localize("UTC") if result.tzinfo is None else result.tz_convert("UTC")


def extract_orders(source_path: str | None = None) -> pd.DataFrame:
    if source_path is not None:
        path = Path(source_path)
        if not path.is_file():
            raise FileNotFoundError(f"CSV não encontrado: {path}")
        return pd.read_csv(path, dtype={"order_id": str, "customer_id": str})
    rng = np.random.default_rng(42)
    n = 1200
    created = pd.Timestamp("2026-01-01", tz="UTC") + pd.to_timedelta(rng.integers(0, 181 * 24, n), unit="h")
    sla = rng.choice([3, 5, 7, 10], n)
    delivered = created + pd.to_timedelta(sla * rng.uniform(.45, 1.22, n), unit="D")
    states = rng.choice(["Entregue", "Em Trânsito", "Pendente", "Cancelado"], n, p=[.86, .07, .03, .04])
    states = np.where((states == "Entregue") & (delivered > parse_as_of(DEMO_AS_OF)), "Em Trânsito", states)
    return pd.DataFrame({
        "order_id": [f"PED-{10001+i}" for i in range(n)],
        "created_at": created.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "delivered_at": [date.isoformat() if state == "Entregue" else None for date, state in zip(delivered, states)],
        "status": states,
        "carrier": rng.choice(["Rota Sul", "Via Norte", "Expresso BR", "TransLog"], n),
        "region": rng.choice(REGIONS, n, p=[.25, .35, .18, .08, .14]),
        "weight_kg": np.round(rng.uniform(.2, 30, n), 2),
        "freight_cost": np.round(rng.uniform(18, 85, n), 2),
        "sla_days": sla,
        "customer_id": [f"CLI-{i}" for i in rng.integers(100, 999, n)],
    })


def clean_orders(raw: pd.DataFrame, as_of: pd.Timestamp) -> tuple[pl.DataFrame, pd.DataFrame, dict]:
    """Rejeita dados inválidos, preservando seus valores e motivos na quarentena."""
    missing = sorted(set(REQUIRED) - set(raw.columns))
    if missing:
        raise ValueError("Colunas obrigatórias ausentes: " + ", ".join(missing))
    df = raw[REQUIRED].copy()
    reasons = pd.Series("", index=df.index)

    def reject(mask, reason):
        nonlocal reasons
        reasons = reasons + pd.Series(np.where(mask, reason + "; ", ""), index=df.index)

    for col in ["order_id", "status", "carrier", "region", "customer_id"]:
        df[col] = df[col].astype("string").str.strip()
        reject(df[col].isna() | df[col].eq("").fillna(False), f"{col} obrigatório")
    reject(~df.status.isin(STATUSES), "status desconhecido")
    reject(~df.region.isin(REGIONS), "região desconhecida")
    df["created_at"] = pd.to_datetime(df.created_at, errors="coerce", utc=True, format="mixed")
    df["delivered_at"] = pd.to_datetime(df.delivered_at, errors="coerce", utc=True, format="mixed")
    reject(df.created_at.isna() | (df.created_at > as_of), "data de criação inválida ou futura")
    supplied_delivery = raw.delivered_at.notna() & raw.delivered_at.astype(str).str.strip().ne("")
    reject(supplied_delivery & df.delivered_at.isna(), "data de entrega inválida")
    reject((df.status == "Entregue") & df.delivered_at.isna(), "entregue sem data")
    reject((df.status != "Entregue") & df.delivered_at.notna(), "entrega incompatível com status")
    reject((df.delivered_at < df.created_at) | (df.delivered_at > as_of), "entrega anterior à criação ou futura")
    for col in ["weight_kg", "freight_cost", "sla_days"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
        reject(~np.isfinite(df[col]) | (df[col] < 0), f"{col} inválido")
    reject((df.sla_days <= 0) | (df.sla_days.mod(1) != 0), "SLA deve ser inteiro positivo")
    # A primeira ocorrência válida vence; uma linha inválida não descarta uma válida posterior.
    valid = reasons.eq("")
    duplicate = pd.Series(False, index=df.index)
    duplicate.loc[valid] = df.loc[valid, "order_id"].duplicated(keep="first")
    reject(duplicate, "pedido duplicado")
    quarantine = raw.loc[reasons.ne("")].copy()
    quarantine["rejection_reason"] = reasons.loc[reasons.ne("")].str.rstrip("; ")
    clean = df.loc[reasons.eq("")].copy()
    clean["status"] = clean.status.replace("Atrasado", "Em Trânsito")
    clean["sla_days"] = clean.sla_days.astype("int64")
    silver = pl.from_pandas(clean).with_columns([
        (pl.col("created_at") + pl.duration(days=pl.col("sla_days"))).alias("due_at"),
        ((pl.col("delivered_at") - pl.col("created_at")).dt.total_seconds() / 86400).alias("lead_time_days"),
    ]).with_columns([
        ((pl.col("status") == "Entregue") & (pl.col("delivered_at") <= pl.col("due_at"))).fill_null(False).alias("on_time"),
        ((pl.col("status") == "Entregue") & (pl.col("delivered_at") > pl.col("due_at"))).fill_null(False).alias("late_delivered"),
        (pl.col("status").is_in(["Em Trânsito", "Pendente"]) & (pl.col("due_at") < pl.lit(as_of.to_pydatetime()))).alias("overdue_open"),
    ])
    return silver, quarantine, {"input_rows": len(raw), "accepted_rows": len(clean), "rejected_rows": len(quarantine), "duplicate_rows": int(duplicate.sum())}


def summarize(df: pl.DataFrame, group: str) -> pl.DataFrame:
    return df.group_by(group).agg([
        pl.len().alias("total_orders"),
        (pl.col("status") == "Entregue").sum().alias("delivered"),
        (pl.col("status") == "Cancelado").sum().alias("cancelled"),
        pl.col("on_time").sum().alias("on_time"),
        pl.col("late_delivered").sum().alias("late_delivered"),
        pl.col("overdue_open").sum().alias("overdue_open"),
        pl.col("freight_cost").sum().round(2).alias("total_freight_cost"),
        pl.col("freight_cost").mean().round(2).alias("avg_freight_cost"),
        pl.col("lead_time_days").mean().round(2).alias("avg_lead_time_days"),
    ]).with_columns(
        pl.when(pl.col("delivered") > 0).then(pl.col("on_time") / pl.col("delivered") * 100).otherwise(None).round(2).alias("on_time_pct")
    ).sort(group)


def run_pipeline(source_path: str | None = None, output_dir: str | Path | None = None, as_of: str | None = None,
                 on_progress: Callable[[dict], None] | None = None) -> dict:
    root = Path(output_dir) if output_dir else BASE_DIR / "data"
    for layer in ["bronze", "silver", "gold", "quarantine"]:
        (root / layer).mkdir(parents=True, exist_ok=True)
    reference = parse_as_of(as_of if as_of else (DEMO_AS_OF if source_path is None else None))
    started = datetime.now(timezone.utc)
    stages = []

    def step(name, action):
        tick = perf_counter()
        if on_progress:
            on_progress({"stage": name, "status": "running"})
        try:
            result = action()
        except Exception:
            if on_progress:
                on_progress({"stage": name, "status": "failed", "duration_ms": round((perf_counter() - tick) * 1000, 2)})
            raise
        event = {"stage": name, "status": "success", "duration_ms": round((perf_counter() - tick) * 1000, 2)}
        stages.append(event)
        if on_progress:
            on_progress(event.copy())
        log.info("%s concluída", name)
        return result

    raw = step("Extração", lambda: extract_orders(source_path))
    # Preserva somente as colunas do contrato, sem sobrescrever o dado de origem.
    bronze = raw.copy()
    bronze["ingested_at"] = started.isoformat()
    step("Bronze", lambda: bronze.to_parquet(root / "bronze" / "orders_latest.parquet", index=False))
    def save_silver():
        silver, rejected, quality = clean_orders(raw, reference)
        silver.write_parquet(root / "silver" / "orders_clean.parquet")
        rejected.to_csv(root / "quarantine" / "rejected_orders.csv", index=False)
        return silver, rejected, quality

    silver, rejected, quality = step("Silver", save_silver)

    def gold():
        frames = {"carrier_kpis": summarize(silver, "carrier"), "region_summary": summarize(silver, "region"),
                  "monthly_trend": summarize(silver.with_columns(pl.col("created_at").dt.strftime("%Y-%m").alias("month")), "month")}
        for name, frame in frames.items():
            frame.write_parquet(root / "gold" / f"{name}.parquet")
        return frames

    tables = step("Gold", gold)
    orders = json.loads(silver.write_json())
    report = {"schema_version": 2, "generated_at": started.isoformat(), "as_of": reference.isoformat(),
              "source": "synthetic" if source_path is None else "csv", "quality": quality,
              "stages": stages, "orders": orders, "tables": {name: frame.to_dicts() for name, frame in tables.items()}}
    # Publicação atômica: o dashboard nunca lê um JSON parcialmente escrito.
    target = root / "gold" / "report.json"
    temp = target.with_suffix(".tmp")
    temp.write_text(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8")
    temp.replace(target)
    return report


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", help="CSV no contrato documentado; omitido gera demonstração")
    parser.add_argument("--output-dir", type=Path, help="Diretório de saída das camadas")
    parser.add_argument("--as-of", help="Instante de referência ISO 8601 (UTC se sem fuso)")
    args = parser.parse_args()
    try:
        result = run_pipeline(args.source, args.output_dir, args.as_of)
        log.info("Qualidade: %s", result["quality"])
    except (ValueError, FileNotFoundError) as exc:
        parser.exit(1, f"Erro: {exc}\n")
