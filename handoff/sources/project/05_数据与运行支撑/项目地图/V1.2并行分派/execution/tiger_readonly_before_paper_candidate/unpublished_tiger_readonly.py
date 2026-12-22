"""Read a Tiger account into a private receipt without exposing any order operations."""

import argparse
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from importlib.metadata import PackageNotFoundError, version
import json
import logging
import os
from pathlib import Path
import stat
from tempfile import NamedTemporaryFile


SDK_VERSION = "3.8.1"
ENDPOINTS = frozenset(("accounts", "prime_assets", "positions", "active_orders"))
PAGE_SIZE = 100


class SnapshotError(ValueError):
    pass


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def number(value):
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise SnapshotError("INVALID_BROKER_NUMBER") from None
    if not amount.is_finite():
        raise SnapshotError("INVALID_BROKER_NUMBER")
    return amount


def quantity(value, scale=0):
    scale = 0 if scale is None else scale
    if type(scale) is not int or not 0 <= scale <= 12:
        raise SnapshotError("INVALID_BROKER_QUANTITY_SCALE")
    amount = number(value)
    if scale and amount != amount.to_integral_value():
        raise SnapshotError("INVALID_SCALED_BROKER_QUANTITY")
    return amount.scaleb(-scale)


def text(value):
    return format(value, "f")


def instrument(item):
    for field in ("symbol", "secType"):
        if not item.get(field):
            raise SnapshotError("BROKER_INSTRUMENT_IDENTITY_MISSING")
    return {key: item.get(key) for key in
            ("symbol", "secType", "currency", "market", "exchange", "contractId", "identifier",
             "localSymbol", "expiry", "strike", "right", "multiplier")}


def read_items(data):
    if not isinstance(data.get("items"), list) or any(not isinstance(row, dict) for row in data["items"]):
        raise SnapshotError("BROKER_ITEMS_MISSING")
    return data["items"]


def snapshot(read_broker, account):
    windows = []

    def receive(endpoint, **options):
        start = utc_now()
        body = read_broker(endpoint, account=account, **options)
        end = utc_now()
        if not isinstance(body, dict):
            raise SnapshotError("INVALID_BROKER_DATA")
        windows.append({"endpoint": endpoint, "requested_at": start, "received_at": end})
        return body

    accounts = [row for row in read_items(receive("accounts")) if str(row.get("account")) == account]
    if len(accounts) != 1:
        raise SnapshotError("CONFIGURED_ACCOUNT_NOT_RETURNED")
    profile = {field: accounts[0].get(field) for field in ("accountType", "capability", "status")}
    assets = receive("prime_assets", base_currency="USD", consolidated=True)
    if str(assets.get("accountId")) != account:
        raise SnapshotError("BROKER_ACCOUNT_MISMATCH")
    segments = assets.get("segments")
    if not isinstance(segments, list) or not segments or any(not isinstance(row, dict) for row in segments):
        raise SnapshotError("BROKER_ASSETS_MISSING")
    balances = [
        {"segment": row.get("category"), "currency": row.get("currency"),
         "cash_balance": text(number(row.get("cashBalance"))),
         "cash_available_for_trade": text(number(row.get("cashAvailableForTrade"))),
         "net_liquidation": text(number(row.get("netLiquidation")))}
        for row in segments
    ]
    positions = []
    for row in read_items(receive("positions", sec_type="ALL", market="ALL", currency="ALL")):
        if str(row.get("account")) != account:
            raise SnapshotError("BROKER_ACCOUNT_MISMATCH")
        size = row.get("positionQty")
        position = number(size) if size is not None else quantity(row.get("position"), row.get("positionScale"))
        positions.append({"contract": instrument(row), "quantity": text(position)})

    orders, tokens, seen_ids = [], set(), set()
    token = None
    while True:
        options = {"market": "ALL", "limit": PAGE_SIZE}
        if token:
            options["page_token"] = token
        page = receive("active_orders", **options)
        items = read_items(page)
        for row in items:
            if str(row.get("account")) != account:
                raise SnapshotError("BROKER_ACCOUNT_MISMATCH")
            order_id = row.get("id") or row.get("orderId")
            status = row.get("status")
            if not order_id or not status or str(order_id) in seen_ids:
                raise SnapshotError("BROKER_OPEN_ORDER_IDENTITY_INVALID")
            seen_ids.add(str(order_id))
            size = quantity(row.get("totalQuantity"), row.get("totalQuantityScale"))
            filled = quantity(row.get("filledQuantity"), row.get("filledQuantityScale"))
            if size < filled or filled < 0:
                raise SnapshotError("BROKER_OPEN_ORDER_QUANTITY_INVALID")
            orders.append({"order_id": str(order_id), "contract": instrument(row),
                           "side": row.get("action"), "status": status,
                           "quantity": text(size), "filled": text(filled), "remaining": text(size-filled)})
        token = page.get("nextPageToken")
        if token is None or token == "":
            if "nextPageToken" not in page and len(items) >= PAGE_SIZE:
                raise SnapshotError("BROKER_ORDER_PAGINATION_UNPROVED")
            break
        if not isinstance(token, str) or token in tokens:
            raise SnapshotError("BROKER_ORDER_PAGINATION_LOOP")
        tokens.add(token)

    return {"schema": "03.tiger-read-only-snapshot.v1", "source": "tiger_open_api",
            "scope": "read_only_account_observation", "account": account,
            "account_profile": profile, "asset_updated_timestamp": assets.get("updateTimestamp"),
            "request_windows": windows, "balances": balances, "positions": positions,
            "open_orders": orders}


def sdk_reader(config_path):
    if any(key.startswith("TIGEROPEN_") for key in os.environ):
        raise SnapshotError("TIGER_CONFIG_ENV_OVERRIDE")
    if config_path.is_symlink() or not config_path.is_file():
        raise SnapshotError("TIGER_EXPLICIT_CONFIG_FILE_REQUIRED")
    info = config_path.stat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) & 0o077:
        raise SnapshotError("TIGER_PRIVATE_CONFIG_REQUIRED")
    try:
        installed = version("tigeropen")
    except PackageNotFoundError:
        raise SnapshotError("TIGER_SDK_REQUIRED") from None
    if installed != SDK_VERSION:
        raise SnapshotError("TIGER_SDK_VERSION_UNVERIFIED")

    from tigeropen.common.request import OpenApiRequest
    from tigeropen.tiger_open_client import TigerOpenClient
    from tigeropen.tiger_open_config import SERVER_URL, US_SERVER_URL, TigerOpenClientConfig
    from tigeropen.trade.request.model import AccountsParams, AssetParams, OrdersParams, PositionParams

    config = TigerOpenClientConfig(props_path=str(config_path), enable_dynamic_domain=False)
    if not (config.account and config.tiger_id and config.private_key):
        raise SnapshotError("TIGER_CONFIG_INCOMPLETE")
    if config.server_url not in {SERVER_URL, US_SERVER_URL}:
        raise SnapshotError("TIGER_UNRECOGNIZED_GATEWAY")
    config.timeout = 10
    quiet = logging.Logger("v12_tiger_read_only", level=logging.CRITICAL + 1)
    client = TigerOpenClient(config, logger=quiet)
    models = dict(zip(("accounts", "prime_assets", "positions", "active_orders"),
                      (AccountsParams, AssetParams, PositionParams, OrdersParams), strict=True))

    def read_broker(endpoint, **fields):
        if endpoint not in ENDPOINTS or fields.get("account") != config.account:
            raise SnapshotError("TIGER_READ_SCOPE_VIOLATION")
        params = models[endpoint]()
        if config.secret_key:
            params.secret_key = config.secret_key
        for name, value in fields.items():
            setattr(params, name, value)
        answer = client.execute(OpenApiRequest(endpoint, biz_model=params))
        if not isinstance(answer, dict) or type(answer.get("code")) is not int or answer["code"] != 0:
            raise SnapshotError("TIGER_" + endpoint.upper() + "_REJECTED")
        data = answer.get("data")
        return json.loads(data, parse_float=Decimal) if isinstance(data, str) else data

    return read_broker, config.account


def save_private(path, receipt):
    # Publish a complete file once and retain any earlier receipt at this path.
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
            temporary = Path(file.name)
            json.dump(receipt, file, ensure_ascii=False, indent=2, allow_nan=False,
                      default=lambda value: text(value) if isinstance(value, Decimal) else str(value))
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.link(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    try:
        if os.path.lexists(args.receipt) or not args.receipt.parent.is_dir():
            raise SnapshotError("TIGER_NEW_OUTPUT_PATH_REQUIRED")
        read_broker, account = sdk_reader(args.config.expanduser())
        receipt = snapshot(read_broker, account)
        save_private(args.receipt, receipt)
    except SnapshotError as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}))
        return 2
    except Exception:
        # The SDK may include account data or a signed request in exception text.
        print(json.dumps({"status": "rejected", "reason": "TIGER_READ_OR_RECEIPT_FAILED"}))
        return 2
    print(json.dumps({"status": "read_only_snapshot_saved",
                      "position_count": len(receipt["positions"]), "open_order_count": len(receipt["open_orders"])}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
