import json
import re
from pathlib import Path
from typing import Any

import polars as pl

from dataops.shared.result import DomainError, Err, Ok, Result

_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _safe_run_dir(data_dir: Path, layer: str, run_id: str) -> Result[Path, DomainError]:
    # evita path traversal (.., /, \) via process_id na rota HTTP ou CLI
    if not _RUN_ID_RE.fullmatch(run_id):
        return Err(DomainError("VALIDATION_ERROR", f"process_id inválido: {run_id!r}"))
    return Ok(data_dir / layer / run_id)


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
    dir_res = _safe_run_dir(data_dir, "bronze", run_id)
    if isinstance(dir_res, Err):
        return dir_res
    folder = dir_res.value
    try:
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
    dir_res = _safe_run_dir(data_dir, "gold", run_id)
    if isinstance(dir_res, Err):
        return dir_res
    folder = dir_res.value
    try:
        folder.mkdir(parents=True, exist_ok=True)
        _write_csv(folder / "transactions_products.csv", tx_products)
        _write_csv(folder / "planejado_vs_realizado.csv", consolidated)
        _write_json(folder / "audit_report.json", audit)
        return Ok(folder)
    except OSError as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao salvar gold: {err}"))


def read_audit(data_dir: Path, run_id: str) -> Result[dict[str, Any], DomainError]:
    dir_res = _safe_run_dir(data_dir, "gold", run_id)
    if isinstance(dir_res, Err):
        return dir_res
    path = dir_res.value / "audit_report.json"
    if not path.exists():
        return Err(DomainError("NOT_FOUND", f"artefatos não encontrados para {run_id}"))
    try:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        return Ok(data)
    except (OSError, json.JSONDecodeError) as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao ler audit_report: {err}"))
