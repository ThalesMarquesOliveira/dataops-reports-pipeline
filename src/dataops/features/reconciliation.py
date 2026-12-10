import io
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

import polars as pl

from dataops.features.ingestion import MediaRow
from dataops.shared.result import DomainError, Err, Ok, Result


def read_planned(csv_text: str) -> Result[pl.DataFrame, DomainError]:
    schema = {
        "origem": pl.String,
        "formato": pl.String,
        "objetivo": pl.String,
        "periodo_inicio": pl.Date,
        "periodo_fim": pl.Date,
        "clicks_planejado": pl.Decimal(24, 12),
        "receita_planejado": pl.Decimal(24, 12),
    }
    try:
        df = pl.read_csv(io.StringIO(csv_text), schema=schema)
    except Exception as err:
        return Err(DomainError("VALIDATION_ERROR", f"erro ao ler planejado.csv: {err}"))

    if df.is_empty():
        return Err(DomainError("VALIDATION_ERROR", "planejado.csv esta vazio"))

    df = df.with_columns(pl.col("origem", "formato", "objetivo").str.strip_chars())

    if df.filter(pl.col("periodo_inicio") > pl.col("periodo_fim")).height > 0:
        return Err(DomainError("VALIDATION_ERROR", "periodo_inicio maior que periodo_fim"))

    return Ok(df)


def min_planned_date(df: pl.DataFrame) -> date | None:
    dates: list[date] = df["periodo_inicio"].to_list()
    return min(dates, default=None)


@dataclass(frozen=True, slots=True)
class AuditDeltas:
    clicks_real: Decimal
    receita_real: Decimal
    clicks_plan: Decimal
    receita_plan: Decimal


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    df: pl.DataFrame
    deltas: AuditDeltas


type SqlReconcileFn = Callable[
    [str, tuple[MediaRow, ...], pl.DataFrame],
    Awaitable[Result[ReconciliationResult, DomainError]],
]


def check_deltas(
    deltas: AuditDeltas,
    tolerance: Decimal = Decimal("1e-6"),
) -> Result[AuditDeltas, DomainError]:
    checks = {
        "clicks_real": deltas.clicks_real,
        "receita_real": deltas.receita_real,
        "clicks_plan": deltas.clicks_plan,
        "receita_plan": deltas.receita_plan,
    }
    failed = {k: str(v) for k, v in checks.items() if abs(v) >= tolerance}
    if failed:
        return Err(DomainError("TOTALS_MISMATCH", f"divergencia nos totais SQL: {failed}"))
    return Ok(deltas)


async def run_reconciliation(
    run_sql: SqlReconcileFn,
    run_id: str,
    media: tuple[MediaRow, ...],
    planned: pl.DataFrame,
) -> Result[ReconciliationResult, DomainError]:
    match await run_sql(run_id, media, planned):
        case Err() as err:
            return err
        case Ok(result):
            match check_deltas(result.deltas):
                case Err() as err:
                    return err
                case Ok():
                    return Ok(result)
