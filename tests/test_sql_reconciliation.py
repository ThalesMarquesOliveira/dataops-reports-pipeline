import os
from datetime import date
from decimal import Decimal
from functools import partial
from pathlib import Path
from uuid import uuid4

from dataops.features.ingestion import MediaRow
from dataops.features.reconciliation import read_planned, run_reconciliation
from dataops.infra.postgres import run_sql_reconciliation
from dataops.shared.result import Ok

ROOT = Path(__file__).resolve().parents[1]
DSN = os.getenv("TEST_DATABASE_URL", "postgresql://dataops:dataops@localhost:5433/dataops")
HEADER = "origem,formato,objetivo,periodo_inicio,periodo_fim,clicks_planejado,receita_planejado\n"

run_sql = partial(run_sql_reconciliation, DSN, ROOT / "sql")


def new_run_id():
    return f"test-{uuid4().hex[:8]}"


async def test_planned_csv_totals():
    planned = read_planned((ROOT / "input" / "planejado.csv").read_text(encoding="utf-8"))
    assert isinstance(planned, Ok)

    media = (
        MediaRow(
            date(2026, 11, 3),
            "Meta",
            "Meta_Search_Leads_Lookalike_SP",
            100,
            2000,
            Decimal("320.50"),
        ),
        MediaRow(
            date(2026, 12, 1),
            "GoogleAds",
            "GoogleAds_Video_Leads_Retarget_RJ",
            50,
            1000,
            Decimal("150"),
        ),
    )

    res = await run_reconciliation(run_sql, new_run_id(), media, planned.value)
    assert isinstance(res, Ok)
    assert res.value.df.height == 451


async def test_multiple_audiences_do_not_duplicate_planned():
    planned = read_planned(HEADER + "Meta,Video,Leads,2026-11-01,2026-11-01,100,500.00\n")
    assert isinstance(planned, Ok)

    media = (
        MediaRow(date(2026, 11, 1), "Meta", "Meta_Video_Leads_Aud1_SP", 30, 500, Decimal("120")),
        MediaRow(date(2026, 11, 1), "Meta", "Meta_Video_Leads_Aud2_RJ", 20, 400, Decimal("80")),
    )

    res = await run_reconciliation(run_sql, new_run_id(), media, planned.value)
    assert isinstance(res, Ok)
    assert res.value.df.height == 1

    row = res.value.df.row(0, named=True)
    assert row["clicks_realizado"] == Decimal("50")
    assert row["clicks_planejado"] == Decimal("100")


async def test_unaccent_join():
    planned = read_planned(HEADER + "GoogleAds,Search,Conversão,2026-11-05,2026-11-05,40,200.00\n")
    assert isinstance(planned, Ok)

    media = (
        MediaRow(
            date(2026, 11, 5),
            "GoogleAds",
            "GoogleAds_Search_Conversao_Aud1_SP",
            15,
            300,
            Decimal("75"),
        ),
    )

    res = await run_reconciliation(run_sql, new_run_id(), media, planned.value)
    assert isinstance(res, Ok)
    assert res.value.df.height == 1
