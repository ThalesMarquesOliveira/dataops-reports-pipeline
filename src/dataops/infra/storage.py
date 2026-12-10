import json
from pathlib import Path
from typing import Any

import polars as pl

from dataops.shared.result import DomainError, Err, Ok, Result


def _write_json(path: Path, payload: Any) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def _write_csv(path: Path, df: pl.DataFrame) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.write_csv(tmp)
    tmp.replace(path)


def save_bronze(
    data_dir: Path,
    run_id: str,
    transactions: dict[str, Any],
    products: list[dict[str, Any]],
    media: list[dict[str, Any]],
) -> Result[Path, DomainError]:
    try:
        folder = data_dir / "bronze" / run_id
        folder.mkdir(parents=True, exist_ok=True)
        _write_json(folder / "transactions.json", transactions)
        _write_json(folder / "products.json", products)
        _write_json(folder / "media_performance.json", media)
        return Ok(folder)
    except OSError as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao salvar bronze: {err}"))


def save_gold(
    data_dir: Path,
    run_id: str,
    tx_products: pl.DataFrame,
    consolidated: pl.DataFrame,
    audit: dict[str, Any],
) -> Result[Path, DomainError]:
    try:
        folder = data_dir / "gold" / run_id
        folder.mkdir(parents=True, exist_ok=True)
        _write_csv(folder / "transactions_products.csv", tx_products)
        _write_csv(folder / "planejado_vs_realizado.csv", consolidated)
        _write_json(folder / "audit_report.json", audit)
        return Ok(folder)
    except OSError as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao salvar gold: {err}"))


def read_audit(data_dir: Path, run_id: str) -> Result[dict[str, Any], DomainError]:
    path = data_dir / "gold" / run_id / "audit_report.json"
    if not path.exists():
        return Err(DomainError("NOT_FOUND", f"artefatos não encontrados para {run_id}"))
    try:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        return Ok(data)
    except (OSError, json.JSONDecodeError) as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao ler audit_report: {err}"))
