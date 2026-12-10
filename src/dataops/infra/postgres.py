import asyncio
from decimal import Decimal
from pathlib import Path

import polars as pl
import psycopg

from dataops.features.ingestion import MediaRow
from dataops.features.reconciliation import AuditDeltas, ReconciliationResult
from dataops.shared.result import DomainError, Err, Ok, Result

_ddl_lock = asyncio.Lock()
_bootstrapped: set[tuple[str, Path]] = set()


async def check_db(dsn: str) -> Result[None, DomainError]:
    try:
        async with await psycopg.AsyncConnection.connect(dsn, connect_timeout=3) as conn:
            await conn.execute("SELECT 1")
        return Ok(None)
    except psycopg.Error as err:
        return Err(DomainError("INFRA_ERROR", f"postgres indisponível: {err}"))


async def _ensure_schema(dsn: str, sql_dir: Path) -> None:
    key = (dsn, sql_dir.resolve())
    if key in _bootstrapped:
        return

    ddl_files = (
        "00_schema.sql",
        "01_realizado_taxonomia.sql",
        "02_planejado_diario.sql",
        "03_consolidado.sql",
    )
    # executa o DDL uma unica vez por processo, evitando lock em CREATE VIEW sob concorrencia
    async with _ddl_lock:
        if key in _bootstrapped:
            return
        async with await psycopg.AsyncConnection.connect(dsn) as conn:
            async with conn.cursor() as cur:
                for name in ddl_files:
                    await cur.execute((sql_dir / name).read_bytes())
            await conn.commit()
        _bootstrapped.add(key)


async def run_sql_reconciliation(
    dsn: str,
    sql_dir: Path,
    run_id: str,
    media: tuple[MediaRow, ...],
    planned: pl.DataFrame,
) -> Result[ReconciliationResult, DomainError]:
    gold_cols = [
        "data",
        "origem",
        "formato",
        "objetivo",
        "clicks_realizado",
        "receita_realizada",
        "clicks_planejado",
        "receita_planejado",
    ]

    try:
        await _ensure_schema(dsn, sql_dir)
        async with await psycopg.AsyncConnection.connect(dsn) as conn:
            async with conn.cursor() as cur:
                # limpa apenas o run_id atual para garantir idempotencia sem TRUNCATE global
                await cur.execute(
                    "DELETE FROM bronze_media_performance WHERE run_id = %s", (run_id,)
                )
                await cur.execute("DELETE FROM bronze_planejado WHERE run_id = %s", (run_id,))

                await cur.executemany(
                    """
                    INSERT INTO bronze_media_performance
                        (run_id, report_date, platform, campaign_name, clicks, impressions, cost)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            run_id,
                            m.date,
                            m.platform,
                            m.campaign_name,
                            m.clicks,
                            m.impressions,
                            m.cost,
                        )
                        for m in media
                    ],
                )

                await cur.executemany(
                    """
                    INSERT INTO bronze_planejado
                        (run_id, origem, formato, objetivo, periodo_inicio, periodo_fim,
                         clicks_planejado, receita_planejado)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [(run_id, *row) for row in planned.iter_rows()],
                )

                await cur.execute(
                    """
                    SELECT data, origem, formato, objetivo,
                           clicks_realizado, receita_realizada,
                           clicks_planejado, receita_planejado
                    FROM gold_realizado_vs_planejado
                    WHERE run_id = %s
                    ORDER BY data, origem, formato, objetivo
                    """,
                    (run_id,),
                )
                gold_rows = await cur.fetchall()

                audit_sql = (sql_dir / "04_auditoria_totais.sql").read_bytes()
                await cur.execute(audit_sql, {"run_id": run_id})
                audit_row = await cur.fetchone()

            await conn.commit()
    except (psycopg.Error, OSError) as err:
        return Err(DomainError("INFRA_ERROR", f"erro no postgres: {err}"))

    if audit_row is None:
        return Err(DomainError("INFRA_ERROR", "query de auditoria não retornou resultado"))

    gold_df = (
        pl.DataFrame(gold_rows, schema=gold_cols, orient="row")
        if gold_rows
        else pl.DataFrame({c: [] for c in gold_cols})
    )
    deltas = AuditDeltas(
        clicks_real=Decimal(audit_row[0]),
        receita_real=Decimal(audit_row[1]),
        clicks_plan=Decimal(audit_row[2]),
        receita_plan=Decimal(audit_row[3]),
    )
    return Ok(ReconciliationResult(df=gold_df, deltas=deltas))
