from datetime import date, datetime
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, cast

from dataops.shared.result import DomainError, Err, Ok, Result


def sanitize_transactions(raw_transactions: dict[str, Any]) -> dict[str, dict[str, Any]]:
    clean: dict[str, dict[str, Any]] = {}
    for tx_id, data in raw_transactions.items():
        user: dict[str, Any] = data.get("user_data") or {}
        clean[tx_id] = {
            "date": data.get("date", ""),
            "user_data": {
                "city": str(user.get("city", "")).strip(),
                "state": str(user.get("state", "")).strip(),
            },
        }
    return clean
def parse_tx_date(raw_date: str) -> Result[date, DomainError]:
    text = raw_date.strip()
    try:
        return Ok(datetime.fromisoformat(text).date())
    except ValueError:
        return Err(DomainError("VALIDATION_ERROR", f"data de transação inválida: {raw_date!r}"))

TWO_PLACES = Decimal("0.01")


@dataclass(frozen=True, slots=True)
class JoinedRow:
    transaction_id: str
    date: str
    user_city: str
    user_state: str
    sku: str
    description: str
    color: str
    product_price: Decimal
    quantity: int


def join_transactions(
    raw_transactions: dict[str, Any],
    raw_products: list[dict[str, Any]],
) -> Result[tuple[JoinedRow, ...], DomainError]:
    clean_txs = sanitize_transactions(raw_transactions)
    items: list[tuple[date, JoinedRow]] = []

    for batch in raw_products:
        tx_id = str(batch.get("transaction_id", "")).strip()
        tx = clean_txs.get(tx_id)
        if tx is None:
            return Err(DomainError("VALIDATION_ERROR", f"produto órfão sem transação: {tx_id!r}"))

        match parse_tx_date(str(tx["date"])):
            case Err() as err:
                return err
            case Ok(tx_date):
                pass

        user = tx["user_data"]
        products = batch.get("products")
        if not isinstance(products, list):
            return Err(DomainError("VALIDATION_ERROR", f"lista de produtos inválida em {tx_id!r}"))
        product_list = cast(list[dict[str, Any]], products)

        for prod in product_list:
            try:
                price = Decimal(str(prod["product_price"])).quantize(TWO_PLACES)
                row = JoinedRow(
                    transaction_id=tx_id,
                    date=tx_date.strftime("%d/%m/%Y"),
                    user_city=user["city"],
                    user_state=user["state"],
                    sku=str(prod["SKU"]).strip(),
                    description=str(prod["description"]).strip(),
                    color=str(prod["color"]).strip(),
                    product_price=price,
                    quantity=int(prod["quantity"]),
                )
                items.append((tx_date, row))
            except (KeyError, TypeError, ValueError, InvalidOperation) as err:
                return Err(DomainError("VALIDATION_ERROR", f"produto inválido em {tx_id!r}: {err}"))

    items.sort(key=lambda pair: (pair[0], pair[1].transaction_id, pair[1].sku))
    return Ok(tuple(row for _, row in items))