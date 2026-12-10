import logging
import os
import tempfile
from datetime import date
from functools import partial
from pathlib import Path
from typing import Any

import anyio
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from dataops.features.ingestion import collect_reports, report_window
from dataops.features.reconciliation import min_planned_date, read_planned, run_reconciliation
from dataops.features.transactions_join import join_transactions, sanitize_transactions
from dataops.infra.postgres import check_db, run_sql_reconciliation
from dataops.infra.reports_api import make_reports_api
from dataops.infra.storage import read_audit, save_bronze, save_gold
from dataops.shared.config import AppSettings, load_settings
from dataops.shared.result import DomainError, Err, ErrorCode, Ok, Result


def _resolve_root() -> Path:
    env_root = os.getenv("APP_ROOT")
    if env_root:
        return Path(env_root)
    candidate = Path(__file__).resolve().parents[2]
    return candidate if (candidate / "sql").exists() else Path.cwd()


def _check_writable_dir(data_dir: Path) -> None:
    data_dir.mkdir(parents=True, exist_ok=True)
    # testa escrita real para nao dar falso positivo quando o volume esta como root
    fd, tmp_name = tempfile.mkstemp(prefix=".healthcheck_", dir=data_dir)
    os.close(fd)
    Path(tmp_name).unlink(missing_ok=True)


ROOT = _resolve_root()
log = logging.getLogger("dataops")

HTTP_STATUS: dict[ErrorCode, int] = {
    "INVALID_WINDOW": 400,
    "NOT_FOUND": 404,
    "VALIDATION_ERROR": 422,
    "TOTALS_MISMATCH": 422,
    "AUTH_FAILED": 502,
    "EXTERNAL_API_ERROR": 502,
    "INFRA_ERROR": 503,
    "REPORT_TIMEOUT": 504,
}


class RunRequest(BaseModel):
    process_id: str | None = None
    start: date | None = None
    end: date | None = None


async def run_pipeline(
    settings: AppSettings,
    process_id: str | None = None,
    start: date | None = None,
    end: date | None = None,
    planned_csv: Path = ROOT / "input" / "planejado.csv",
    sql_dir: Path = ROOT / "sql",
    http_client: httpx.AsyncClient | None = None,
) -> Result[dict[str, Any], DomainError]:
    try:
        csv_text = await anyio.to_thread.run_sync(planned_csv.read_text, "utf-8")
    except OSError as err:
        return Err(DomainError("INFRA_ERROR", f"erro ao ler {planned_csv}: {err}"))

    planned_res = await anyio.to_thread.run_sync(read_planned, csv_text)
    if isinstance(planned_res, Err):
        return planned_res
    planned_df = planned_res.value

    client = http_client or httpx.AsyncClient(timeout=30.0)
    try:
        generate, check, get_data = make_reports_api(client, settings)
        run_id = process_id

        if not run_id:
            win_res = report_window(date.today(), start, end, min_planned_date(planned_df))
            if isinstance(win_res, Err):
                return win_res

            gen_res = await generate(win_res.value)
            if isinstance(gen_res, Err):
                return gen_res
            run_id = gen_res.value
            log.info("relatorio solicitado: process_id=%s", run_id)

        log.info("aguardando relatorio ficar pronto: process_id=%s", run_id)
        reports_res = await collect_reports(
            check, get_data, run_id, timeout=float(settings.poll_timeout_seconds)
        )
        if isinstance(reports_res, Err):
            return reports_res
        reports = reports_res.value
    finally:
        if http_client is None:
            await client.aclose()

    clean_txs = sanitize_transactions(reports.transactions)
    media_json = [
        {
            "date": m.date.isoformat(),
            "platform": m.platform,
            "campaign_name": m.campaign_name,
            "clicks": m.clicks,
            "impressions": m.impressions,
            "cost": str(m.cost),
        }
        for m in reports.media
    ]

    bronze_res = await anyio.to_thread.run_sync(
        save_bronze, settings.data_dir, run_id, clean_txs, reports.products, media_json
    )
    if isinstance(bronze_res, Err):
        return bronze_res

    join_res = await anyio.to_thread.run_sync(join_transactions, clean_txs, reports.products)
    if isinstance(join_res, Err):
        return join_res

    run_sql = partial(run_sql_reconciliation, settings.database_url, sql_dir)
    rec_res = await run_reconciliation(run_sql, run_id, reports.media, planned_df)
    if isinstance(rec_res, Err):
        return rec_res
    rec = rec_res.value

    gold_dir = settings.data_dir / "gold" / run_id
    audit: dict[str, Any] = {
        "process_id": run_id,
        "rows": {
            "transactions_products": join_res.value.height,
            "planejado_vs_realizado": rec.df.height,
        },
        "deltas": {
            "clicks_real": str(rec.deltas.clicks_real),
            "receita_real": str(rec.deltas.receita_real),
            "clicks_plan": str(rec.deltas.clicks_plan),
            "receita_plan": str(rec.deltas.receita_plan),
        },
        "adr_cost_as_receita": (
            "API media_performance retorna 'cost' em vez de 'receita'; "
            "mantido na Bronze e mapeado como 'receita_realizada' na Silver."
        ),
        "artifacts": {
            "transactions_products": str(gold_dir / "transactions_products.csv"),
            "planejado_vs_realizado": str(gold_dir / "planejado_vs_realizado.csv"),
            "audit_report": str(gold_dir / "audit_report.json"),
        },
    }

    gold_res = await anyio.to_thread.run_sync(
        save_gold, settings.data_dir, run_id, join_res.value, rec.df, audit
    )
    if isinstance(gold_res, Err):
        return gold_res

    log.info("pipeline concluido: process_id=%s gold=%s", run_id, gold_res.value)
    return Ok(audit)


def create_app(settings: AppSettings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    if not logging.getLogger().handlers:
        logging.basicConfig(level=cfg.log_level, format="%(asctime)s %(levelname)s %(message)s")

    app = FastAPI(title="DataOps Reports Pipeline", docs_url="/docs" if cfg.enable_docs else None)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(cfg.cors_origins),
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.get("/health")
    async def health() -> dict[str, str]:
        res = await check_db(cfg.database_url)
        if isinstance(res, Err):
            raise HTTPException(status_code=503, detail=res.error.message)
        try:
            await anyio.to_thread.run_sync(_check_writable_dir, cfg.data_dir)
        except OSError as err:
            raise HTTPException(status_code=503, detail=f"data_dir sem escrita: {err}") from err
        return {"status": "ok"}

    @app.post("/v1/pipelines/run")
    async def trigger_pipeline(body: RunRequest | None = None) -> dict[str, Any]:
        req = body or RunRequest()
        res = await run_pipeline(cfg, req.process_id, req.start, req.end)
        if isinstance(res, Err):
            raise HTTPException(status_code=HTTP_STATUS[res.error.code], detail=res.error.message)
        return res.value

    @app.get("/v1/artifacts/{process_id}")
    async def get_artifacts(process_id: str) -> dict[str, Any]:
        res = await anyio.to_thread.run_sync(read_audit, cfg.data_dir, process_id)
        if isinstance(res, Err):
            raise HTTPException(status_code=HTTP_STATUS[res.error.code], detail=res.error.message)
        return res.value

    return app


app = create_app()
