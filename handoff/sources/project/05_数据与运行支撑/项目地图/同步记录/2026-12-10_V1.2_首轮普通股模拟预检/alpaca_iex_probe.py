"""Capture a small Alpaca IEX market-data receipt without storing credentials."""

import argparse
from datetime import datetime, timedelta, timezone
from getpass import GetPassWarning, getpass
from http.client import HTTPException, HTTPSConnection
import json
import math
from pathlib import Path
import ssl
import sys
from tempfile import NamedTemporaryFile
from time import monotonic, sleep
from warnings import simplefilter
from zoneinfo import ZoneInfo

import certifi
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect


URL = "wss://stream.data.alpaca.markets/v2/iex"
SYMBOL = "AAPL"
MAX_AGE_SECONDS = 30
MAX_START_DELAY = timedelta(minutes=5)


def collect(message, received_at, not_before=None, *, symbol=SYMBOL):
    kind = message.get("T")
    if kind not in {"q", "t"} or message.get("S") != symbol:
        return None
    timestamp = datetime.fromisoformat(message["t"].replace("Z", "+00:00"))
    age = (received_at - timestamp).total_seconds()
    if not -2 <= age <= MAX_AGE_SECONDS or (not_before and timestamp < not_before):
        return None
    result = {
        "symbol": symbol,
        "market_time": message["t"],
        "received_at_utc": received_at.isoformat(),
        "age_seconds": round(age, 3),
        "conditions": message.get("c"),
    }
    if kind == "t":
        if (message.get("x") == "V" and math.isfinite(message["p"])
                and message["p"] > 0 and type(message["s"]) is int and message["s"] > 0):
            result.update(exchange="V", trade_price=message["p"], trade_size_shares=message["s"])
            return "trade", result
        return None
    if (message.get("ax") == message.get("bx") == "V"
            and all(math.isfinite(message[k]) for k in ("ap", "bp"))
            and 0 < message["bp"] <= message["ap"]
            and all(type(message[k]) is int and message[k] > 0 for k in ("as", "bs"))):
        result.update(exchange="V", ask_price=message["ap"], bid_price=message["bp"],
                      ask_size_round_lots=message["as"], bid_size_round_lots=message["bs"])
        return "quote", result
    return None


def capture(receipt, key_id, secret, not_before=None, *, symbol=SYMBOL):
    credentials_provided = bool(key_id and secret)
    with connect(URL, ssl=ssl.create_default_context(cafile=certifi.where()),
                 open_timeout=10, close_timeout=2) as socket:
        welcome = json.loads(socket.recv(timeout=8))
        receipt["connected"] = any(frame.get("T") == "success" and frame.get("msg") == "connected"
                                   for frame in welcome)
        if not receipt["connected"]:
            receipt["status"] = "missing_connection_ack"
            return
        if credentials_provided:
            socket.send(json.dumps({"action": "auth", "key": key_id, "secret": secret}))
            auth = json.loads(socket.recv(timeout=8))
            receipt["authenticated"] = any(frame.get("T") == "success"
                                           and frame.get("msg") == "authenticated" for frame in auth)
            if not receipt["authenticated"]:
                receipt["status"] = "auth_rejected"
                receipt["service_codes"] = [frame["code"] for frame in auth if type(frame.get("code")) is int]
                return
        socket.send(json.dumps({"action": "subscribe", "quotes": [symbol], "trades": [symbol]}))
        receipt["status"] = "waiting_for_fresh_quote" if credentials_provided else "connection_only"
        deadline = monotonic() + (90 if credentials_provided else 4)
        while monotonic() < deadline:
            try:
                frames = json.loads(socket.recv(timeout=max(0, deadline - monotonic())))
            except TimeoutError:
                break
            received_at = datetime.now(timezone.utc)
            for frame in frames:
                if frame.get("T") == "error":
                    if type(frame.get("code")) is int:
                        receipt["service_codes"] = [frame["code"]]
                    receipt["status"] = "subscription_rejected" if credentials_provided else "connection_only"
                    return
                if frame.get("T") == "subscription":
                    receipt["subscribed"] = all(symbol in frame.get(channel, []) for channel in ("quotes", "trades"))
                if receipt["subscribed"]:
                    if frame.get("S") == symbol and frame.get("T") in {"q", "t"}:
                        receipt["frames_seen"][frame["T"]] += 1
                    observed = collect(frame, received_at, not_before, symbol=symbol)
                    if observed:
                        receipt.setdefault(*observed)
            if "quote" in receipt and "trade" in receipt:
                break
        if receipt["subscribed"] and "quote" in receipt:
            receipt["status"] = "verified_fresh_iex_quote"
        elif credentials_provided:
            receipt["status"] = "no_fresh_iex_quote" if receipt["subscribed"] else "missing_subscription_ack"


def check_latest_quote(key_id, secret, *, symbol=SYMBOL):
    """Distinguish a rejected stream from access to the IEX quote snapshot."""
    connection = HTTPSConnection("data.alpaca.markets", timeout=8,
                                 context=ssl.create_default_context(cafile=certifi.where()))
    try:
        connection.request("GET", f"/v2/stocks/{symbol}/quotes/latest?feed=iex", headers={
            "APCA-API-KEY-ID": key_id, "APCA-API-SECRET-KEY": secret,
        })
        response = connection.getresponse()
        result = {"http_status": response.status}
        if response.status == 200:
            quote = json.loads(response.read(16_384)).get("quote") or {}
            if isinstance(quote.get("t"), str):
                result["market_time"] = quote["t"]
        return result
    except (HTTPException, OSError, ValueError) as error:
        return {"error_type": type(error).__name__}
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connection-only", action="store_true", help="Check the public connection without a key")
    parser.add_argument("--symbol", choices=("AAPL", "WMT", "MSFT"), default=SYMBOL)
    parser.add_argument("--at", help="One-time start, in ISO 8601 format with a time zone offset")
    args = parser.parse_args()
    starts_at = None
    if args.at:
        if args.connection_only:
            parser.error("--at cannot be used with --connection-only.")
        try:
            starts_at = datetime.fromisoformat(args.at)
        except ValueError:
            parser.error("Invalid ISO 8601 start time.")
        if starts_at.tzinfo is None or datetime.now(timezone.utc) > starts_at + MAX_START_DELAY:
            parser.error("Use a start time with a time zone offset no more than five minutes in the past.")
    if not args.connection_only and not sys.stdin.isatty():
        parser.error("Enter the credentials in a local interactive Terminal.")
    key_id = secret = ""
    if not args.connection_only:
        simplefilter("error", GetPassWarning)
        try:
            key_id = getpass("Alpaca Paper API Key ID (hidden): ").strip()
            secret = getpass("Alpaca Paper Secret Key (hidden): ").strip()
        except GetPassWarning:
            parser.error("Unable to hide terminal input. No credentials were sent.")
        if not key_id or not secret:
            parser.error("Both fields are required. No credentials were stored.")
    if starts_at:
        print(f"One-time market data check at {starts_at.isoformat()}. Keep this Terminal window open.", flush=True)
        remaining = (starts_at - datetime.now(timezone.utc)).total_seconds()
        while remaining > 0:
            sleep(min(remaining, 30))
            remaining = (starts_at - datetime.now(timezone.utc)).total_seconds()
    receipt = {
        "feed": "iex", "endpoint": URL, "symbol": args.symbol,
        "scope": "market_data_observation_only",
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "connected": False, "authenticated": False, "subscribed": False,
        "frames_seen": {"q": 0, "t": 0},
    }
    if starts_at:
        receipt["scheduled_at_utc"] = starts_at.astimezone(timezone.utc).isoformat()
    if starts_at and datetime.now(timezone.utc) > starts_at + MAX_START_DELAY:
        receipt["status"] = "missed_scheduled_window"
    else:
        try:
            capture(receipt, key_id, secret, starts_at, symbol=args.symbol)
        except (OSError, WebSocketException, ValueError, KeyError, TypeError) as error:
            receipt.update(status="probe_error", error_type=type(error).__name__)
        if not args.connection_only and receipt["status"] != "verified_fresh_iex_quote":
            receipt["latest_quote_check"] = check_latest_quote(key_id, secret, symbol=args.symbol)
    receipt["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    name = "alpaca_iex_connection.json" if args.connection_only else "alpaca_iex_live.json"
    if starts_at:
        session = starts_at.astimezone(ZoneInfo("America/New_York")).date()
        name = f"alpaca_iex_open_{session}.json"
    if args.symbol != SYMBOL:
        name = f"{Path(name).stem}_{args.symbol.lower()}.json"
    destination = Path(__file__).with_name(name)
    with NamedTemporaryFile(mode="w", dir=destination.parent, delete=False) as temp:
        temp.write(json.dumps(receipt, indent=2) + "\n")
    Path(temp.name).replace(destination)
    print(receipt["status"])
    if "service_codes" in receipt:
        print("IEX stream codes:", receipt["service_codes"])
    if "latest_quote_check" in receipt:
        print("IEX snapshot check:", receipt["latest_quote_check"])
    print(destination)
    return 0 if receipt["status"] in {"connection_only", "verified_fresh_iex_quote"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
