from typing import Any, cast

import polars as pl

from dataops.shared.result import DomainError, Err, Ok, Result


def sanitize_transactions(raw: dict[str, Any]) -> dict[str, dict[str, Any]]:
    # projeta apenas cidade e estado para que PII nunca chegue na Bronze ou Gold
    clean: dict[str, dict[str, Any]] = {}
    for tx_id, data in raw.items():
        user: dict[str, Any] = data.get("user_data") or {}
        clean[tx_id] = {
            "date": data.get("date", ""),
            "user_data": {
                "city": str(user.get("city", "")).strip(),
                "state": str(user.get("state", "")).strip(),
            },
        }
    return clean


def join_transactions(
    raw_transactions: dict[str, Any],
    raw_products: list[dict[str, Any]],
) -> Result[pl.DataFrame, DomainError]:
    clean_txs = sanitize_transactions(raw_transactions)

    tx_rows = [
        {
            "transaction_id": tx_id,
            "raw_date": str(data["date"]),
            "user_city": data["user_data"]["city"],
            "user_state": data["user_data"]["state"],
        }
        for tx_id, data in clean_txs.items()
    ]

    prod_rows: list[dict[str, Any]] = []
    for batch in raw_products:
        tx_id = str(batch.get("transaction_id", "")).strip()
        products = batch.get("products")
        if not isinstance(products, list):
            return Err(DomainError("VALIDATION_ERROR", f"produtos invalidos em {tx_id!r}"))

        for p in cast(list[dict[str, Any]], products):
            try:
                prod_rows.append(
                    {
                        "transaction_id": tx_id,
                        "SKU": str(p["SKU"]),
                        "description": str(p["description"]),
                        "color": str(p["color"]),
                        "product_price": str(p["product_price"]),
                        "quantity": int(p["quantity"]),
                    }
                )
            except (KeyError, TypeError, ValueError) as err:
                return Err(DomainError("VALIDATION_ERROR", f"item invalido em {tx_id!r}: {err}"))

    cols = [
        "transaction_id",
        "date",
        "user_city",
        "user_state",
        "SKU",
        "description",
        "color",
        "product_price",
        "quantity",
    ]
    if not prod_rows:
        return Ok(pl.DataFrame({c: [] for c in cols}))
    if not tx_rows:
        return Err(DomainError("VALIDATION_ERROR", "produtos sem nenhuma transação"))

    tx_df = pl.DataFrame(tx_rows).with_columns(pl.col(pl.String).str.strip_chars())
    prod_df = pl.DataFrame(prod_rows).with_columns(pl.col(pl.String).str.strip_chars())

    # anti-join garante que nenhum produto orfao passe silenciosamente
    orphans = prod_df.join(tx_df, on="transaction_id", how="anti")
    if not orphans.is_empty():
        ids = orphans["transaction_id"].unique().to_list()
        return Err(DomainError("VALIDATION_ERROR", f"produtos sem transação: {ids}"))

    try:
        tx_df = tx_df.with_columns(
            pl.col("raw_date").str.slice(0, 10).str.to_date("%Y-%m-%d").alias("tx_date")
        )
        prod_df = prod_df.with_columns(pl.col("product_price").cast(pl.Decimal(18, 2)))
    except pl.exceptions.PolarsError as err:
        return Err(DomainError("VALIDATION_ERROR", f"erro ao converter tipos: {err}"))

    result = (
        prod_df.join(tx_df, on="transaction_id", how="inner")
        .sort(["tx_date", "transaction_id", "SKU"])
        .with_columns(pl.col("tx_date").dt.strftime("%d/%m/%Y").alias("date"))
        .select(cols)
    )
    return Ok(result)
