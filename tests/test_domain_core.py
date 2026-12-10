from datetime import date, timedelta
from decimal import Decimal

from dataops.features.ingestion import parse_media_rows, report_window
from dataops.features.reconciliation import (
    AuditDeltas,
    check_deltas,
    min_planned_date,
    read_planned,
)
from dataops.features.transactions_join import join_transactions, sanitize_transactions
from dataops.shared.result import Err, Ok


def test_window_limits():
    today = date.today()

    ok = report_window(today, planned_start=today - timedelta(days=30))
    assert isinstance(ok, Ok)
    assert ok.value.start == today - timedelta(days=30)

    # quando o planejado fica mais antigo que 60 dias, clampa automaticamente ao teto
    clamped = report_window(today, planned_start=today - timedelta(days=90))
    assert isinstance(clamped, Ok)
    assert clamped.value.start == today - timedelta(days=59)

    over_60 = report_window(today, start=today - timedelta(days=60), end=today)
    assert isinstance(over_60, Err) and over_60.error.code == "INVALID_WINDOW"

    future = report_window(today, end=today + timedelta(days=1))
    assert isinstance(future, Err) and future.error.code == "INVALID_WINDOW"


def test_media_needs_five_parts():
    row = {
        "date": "2026-11-03",
        "platform": "Meta",
        "campaign_name": "Meta_Video_Leads_Lookalike_SP",
        "clicks": 120,
        "impressions": 3500,
        "cost": 450.75,
    }
    res = parse_media_rows([row])
    assert isinstance(res, Ok)
    assert res.value[0].cost == Decimal("450.75")

    bad = parse_media_rows([{**row, "campaign_name": "Meta_Video_Leads"}])
    assert isinstance(bad, Err) and bad.error.code == "VALIDATION_ERROR"


def test_join_removes_pii_and_formats_date():
    txs = {
        "tx-1": {
            "date": "2026-11-03 18:06:48",
            "user_data": {
                "city": "São Paulo",
                "state": "SP",
                "name": "Maria",
                "email": "maria@test.com",
                "phone_number": "11999999999",
                "address": "Rua X",
                "zipcode": "01000-000",
                "birthdate": "1990-01-01",
            },
        }
    }
    prods = [
        {
            "transaction_id": "tx-1",
            "products": [
                {
                    "SKU": "SKU-2",
                    "description": "Camiseta",
                    "color": "Azul",
                    "product_price": "296.28",
                    "quantity": 2,
                }
            ],
        }
    ]

    clean = sanitize_transactions(txs)
    assert set(clean["tx-1"]["user_data"]) == {"city", "state"}

    res = join_transactions(txs, prods)
    assert isinstance(res, Ok)
    row = res.value.row(0, named=True)
    assert row["date"] == "03/11/2026"
    assert row["product_price"] == Decimal("296.28")
    assert len(res.value.columns) == 9


def test_orphan_product_fails():
    prods = [
        {
            "transaction_id": "nao-existe",
            "products": [
                {
                    "SKU": "SKU-1",
                    "description": "Shorts",
                    "color": "Preto",
                    "product_price": "50.00",
                    "quantity": 1,
                }
            ],
        }
    ]
    res = join_transactions({}, prods)
    assert isinstance(res, Err) and res.error.code == "VALIDATION_ERROR"


def test_planned_csv_validation():
    header = (
        "origem,formato,objetivo,periodo_inicio,periodo_fim,clicks_planejado,receita_planejado\n"
    )

    ok = read_planned(header + "Meta,Search,Leads,2026-10-26,2026-11-24,2336,9964.99\n")
    assert isinstance(ok, Ok)
    assert min_planned_date(ok.value) == date(2026, 10, 26)

    bad = read_planned(header + "Meta,Search,Leads,2026-11-24,2026-10-26,2336,9964.99\n")
    assert isinstance(bad, Err) and bad.error.code == "VALIDATION_ERROR"


def test_deltas_tolerance():
    ok = check_deltas(AuditDeltas(Decimal("0"), Decimal("1e-9"), Decimal("0"), Decimal("1e-8")))
    assert isinstance(ok, Ok)

    fail = check_deltas(AuditDeltas(Decimal("0"), Decimal("0.01"), Decimal("0"), Decimal("0")))
    assert isinstance(fail, Err) and fail.error.code == "TOTALS_MISMATCH"
