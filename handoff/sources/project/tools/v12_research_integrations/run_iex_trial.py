"""Run the approved one-share local IEX trial exactly once in its fixed window."""

import argparse
from datetime import datetime, timedelta, timezone
from decimal import InvalidOperation
import fcntl
from getpass import GetPassWarning, getpass
from http.client import HTTPException, HTTPSConnection
import json
from pathlib import Path
import ssl
import sys
from tempfile import TemporaryDirectory
from time import sleep
from urllib.parse import urlencode
from urllib.request import urlopen
from warnings import simplefilter

import certifi
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

PROJECT = Path(__file__).resolve().parents[2]
PORTAL = PROJECT / "Investment_OS_2.0"
sys.path[:0] = [str(PORTAL), str(PROJECT)]
from domains.historical_performance import iex_technical as trial
from tools.quant_results_volume import require_external_output


STREAM = "wss://stream.data.alpaca.markets/v2/iex"
POLICY = "http://127.0.0.1:8765/api/user-config/effective?strategy=value"


class MarketFailure(ValueError):
    pass


def utc_now():
    return datetime.now(timezone.utc)


def tls():
    return ssl.create_default_context(cafile=certifi.where())


def wait_until(at):
    while (remaining := (at - utc_now()).total_seconds()) > 0:
        sleep(min(remaining, 30))


def terminal_keys():
    simplefilter("error", GetPassWarning)
    secrets = (getpass("Alpaca Paper API Key ID (hidden): ").strip(),
               getpass("Alpaca Paper Secret Key (hidden): ").strip())
    if not all(secrets):
        raise MarketFailure("PAPER_KEYS_REQUIRED")
    return secrets


def policy_now():
    with urlopen(POLICY, timeout=2) as reply:
        value = json.load(reply)
    return value["configuration"]


def socket_frames(socket, deadline):
    timeout = (deadline - utc_now()).total_seconds()
    if timeout <= 0:
        raise TimeoutError
    frames = json.loads(socket.recv(timeout=min(timeout, 8)))
    for frame in frames:
        if frame.get("T") == "error":
            code = frame.get("code")
            raise MarketFailure(f"IEX_STREAM_ERROR_{code}" if type(code) is int else "IEX_STREAM_ERROR")
    return frames


def opening_result(key, secret):
    end = trial.instant(trial.WINDOW_END)
    diagnostics = {"quotes_seen": 0, "halt_status_seen": False, "subscribed": False,
                   "eligible_quotes_expired_during_risk_check": 0}
    try:
        with connect(STREAM, ssl=tls(), open_timeout=8, close_timeout=2) as socket:
            if {"T": "success", "msg": "connected"} not in socket_frames(socket, end):
                raise MarketFailure("IEX_NO_CONNECTION_ACK")
            socket.send(json.dumps({"action": "auth", "key": key, "secret": secret}))
            if {"T": "success", "msg": "authenticated"} not in socket_frames(socket, end):
                raise MarketFailure("IEX_NO_AUTH_ACK")
            socket.send(json.dumps({"action": "subscribe", "quotes": [trial.SYMBOL], "statuses": [trial.SYMBOL]}))
            ack = next((frame for frame in socket_frames(socket, end) if frame.get("T") == "subscription"), {})
            if not all(trial.SYMBOL in ack.get(k, []) for k in ("quotes", "statuses")):
                raise MarketFailure("IEX_QUOTES_OR_STATUS_SUBSCRIPTION_UNCONFIRMED")
            diagnostics["subscribed"] = True
            halted = False
            while utc_now() < end:
                try:
                    frames = socket_frames(socket, end)
                except TimeoutError:
                    continue
                received = utc_now()
                for frame in frames:
                    if frame.get("S") != trial.SYMBOL:
                        continue
                    if frame.get("T") == "s":
                        code = frame.get("sc")
                        if code in {"H", "Q", "P", "2"}:
                            halted = diagnostics["halt_status_seen"] = True
                        elif code in {"T", "3"}:
                            halted = False
                    if frame.get("T") != "q":
                        continue
                    diagnostics["quotes_seen"] += 1
                    if halted or trial.usable_ask(frame, received) is None:
                        continue
                    policy = policy_now()
                    matched_at = utc_now()
                    if trial.usable_ask(frame, matched_at) is None:
                        diagnostics["eligible_quotes_expired_during_risk_check"] += 1
                        continue
                    result = trial.matching_fill(frame, received.isoformat(), matched_at.isoformat(), policy)
                    return result | {"diagnostics": diagnostics}
        reason = "NO_ELIGIBLE_IEX_QUOTE_BEFORE_EXPIRY"
    except MarketFailure as error:
        reason = str(error)
    except trial.replay.Rejected as error:
        reason = error.code
    except (OSError, WebSocketException, InvalidOperation, ValueError, KeyError, TypeError) as error:
        reason = str(error) if str(error) in ("IEX_APPROVED_RISK_POLICY_CHANGED", "IEX_INSUFFICIENT_CASH") else type(error).__name__
    return trial.no_fill(reason, utc_now().isoformat(), diagnostics)


def last_trade(key, secret):
    end = trial.instant(trial.CLOSE)
    lower = end - timedelta(minutes=1)
    params = urlencode({"start": lower.isoformat(), "end": end.isoformat(), "feed": "iex",
                        "currency": "USD", "sort": "desc", "limit": 50})
    connection = HTTPSConnection("data.alpaca.markets", timeout=8, context=tls())
    try:
        connection.request("GET", f"/v2/stocks/{trial.SYMBOL}/trades?{params}", headers={
            "APCA-API-KEY-ID": key, "APCA-API-SECRET-KEY": secret,
        })
        response = connection.getresponse()
        if response.status != 200:
            raise MarketFailure(f"IEX_CLOSE_HTTP_{response.status}")
        trades = json.loads(response.read(128_000)).get("trades") or []
        return next((trade for trade in trades if trade.get("x") == "V" and type(trade.get("s")) is int
                     and trade["s"] > 0 and lower <= trial.instant(trade["t"]) < end
                     and trial.checked_price(trade["p"]) is not None), None)
    finally:
        connection.close()


def collect_close(book, opening, keys):
    wait_until(trial.instant(trial.CLOSE) + timedelta(minutes=2))
    for attempt in range(3):
        require_external_output(book)
        try:
            mark = last_trade(*keys) if opening["positions"] else None
            close = trial.close_report(opening, mark, utc_now().isoformat())
            require_external_output(book)
            trial.write_once(book, "close", close)
            return True
        except MarketFailure as error:
            reason = str(error)
        except (HTTPException, OSError, InvalidOperation, ValueError, KeyError, TypeError) as error:
            reason = "IEX_CLOSE_MARK_UNAVAILABLE" if str(error) == "IEX_CLOSE_MARK_UNAVAILABLE" else type(error).__name__
        if attempt != 2:
            sleep(30)
    require_external_output(book)
    trial.write_once(book, "close_failure", {"reason": reason, "at": utc_now().isoformat()})
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--check-storage", action="store_true", help="Verify external writes without accessing market data")
    args = parser.parse_args()
    book = args.output
    lock_path = book.with_suffix(".lock")
    if book != trial.EXTERNAL_BOOK or book.is_symlink() or lock_path.is_symlink():
        parser.error("Use the approved external path for the trial ledger.")
    try:
        require_external_output(book, lock_path)
        book.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        require_external_output(book, lock_path)
    except (RuntimeError, OSError) as error:
        parser.exit(2, f"{error}\n")
    if args.check_storage:
        with TemporaryDirectory(prefix="iex-storage-check-", dir=book.parent) as scratch:
            test = Path(scratch) / trial.BOOK
            require_external_output(test)
            trial.write_once(test, "storage_probe", {"ok": True})
            require_external_output(test)
            if test.stat().st_dev != book.parent.stat().st_dev or trial.read(test) != {"storage_probe": {"ok": True}}:
                parser.error("Could not read the external SQLite storage probe.")
        print(f"External SQLite write/read passed: {book.parent}")
        return 0
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("The approved IEX trial is already running in another Terminal.")
        saved = trial.read(book)
        if "close" in saved:
            print(f"Trial already completed. http://127.0.0.1:8765{trial.PAGE}")
            return 0
        if "opening" not in saved and utc_now() >= trial.instant(trial.WINDOW_END):
            parser.error("The approved entry window has ended.")
        if not sys.stdin.isatty():
            parser.error("Enter your Paper credentials in a local interactive Terminal.")
        try:
            keys = terminal_keys()
        except (GetPassWarning, MarketFailure):
            parser.error("Both credentials must be entered in a Terminal that can hide input.")
        print("One-time AAPL paper trial armed. Keep this Terminal and Mac on through the close report.", flush=True)
        opening = saved.get("opening")
        if opening is None:
            wait_until(trial.instant(trial.WINDOW_START) - timedelta(seconds=10))
            require_external_output(book, lock_path)
            opening = (opening_result(*keys) if utc_now() < trial.instant(trial.WINDOW_END) else
                       trial.no_fill("WINDOW_MISSED", utc_now().isoformat(), {}))
            require_external_output(book, lock_path)
            opening = trial.write_once(book, "opening", opening)
        print(f"Opening result: {opening['status']}. Waiting for closing report.", flush=True)
        completed = collect_close(book, opening, keys)
    print(f"Close report {'available' if completed else 'pending'}. http://127.0.0.1:8765{trial.PAGE}")
    return 0 if completed else 1


if __name__ == "__main__":
    raise SystemExit(main())
