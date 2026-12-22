"""Read SPY pre-open messages and order sizes from the existing XNAS demonstration capture."""
from collections import Counter
from contextlib import closing
from hashlib import file_digest
import json
from pathlib import Path
import subprocess
import sys

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parents[1] / "research"
sys.path.insert(0, str(RESEARCH / "wave13"))
from inspect_preopen import CUTOFFS as ORIGINAL_CUTS, SIZES, origin, order_snapshot, usd
import inspect_opening
from inspect_opening import QUOTES_START, integer, iter_packets, require, stamp

SOURCE = RESEARCH / "wave13/ny4-xnas-tvitch-a-20230822T132000.pcap.zst"
IDENTITY = RESEARCH / "wave2/run/etf_for_03.json"
IDENTITY_SHA = "de8fcf03828bae6941a415cdceb04c45ccaf2c88baa1c40145430d5c52c34160"
RECEIPT = SOURCE.with_name("zip_preopen.json")
SYMBOL = b"SPY     "
CUTOFFS = tuple(zip(("cut_092800_et", "cut_092929500_et", "cut_092930_et"),
                    (cutoff for _, cutoff in ORIGINAL_CUTS), strict=True))
BY_SYMBOL = {b"R": 11, b"H": 11, b"A": 24, b"F": 24, b"I": 28, b"Q": 19}


def scan(stream):
    locate = None
    first = previous = skipped = 0
    counts, book, wanted = Counter(), {}, set()
    expected, snapshots, indications, directory = {}, {}, [], []
    for number, received, session, start, count, payload in iter_packets(stream):
        require(received >= previous, "PCAP_RECEIPT_CLOCK_REGRESSED")
        first = first or received
        previous = received
        for label, cutoff in CUTOFFS:
            if received >= cutoff and label not in snapshots:
                snapshots[label] = order_snapshot(book, cutoff)
                candidates = snapshots[label]["best_among_tracked_only"]
                wanted.update(row["order_reference"] for row in candidates.values() if row)
        if not count or count == 0xffff:
            continue
        require(session not in expected or expected[session] == start, "PCAP_SEQUENCE_GAP")
        expected[session] = start + count
        cursor = 20
        for offset in range(count):
            size = integer(payload, cursor, cursor+2)
            msg = payload[cursor+2:cursor+2+size]
            cursor += 2+size
            require(size >= 11 and len(msg) == size, "PCAP_MESSAGE_LENGTH_INVALID")
            kind = msg[:1]
            stock_locate = integer(msg, 1, 3)
            symbol_offset = BY_SYMBOL.get(kind)
            if symbol_offset is not None and msg[symbol_offset:symbol_offset+8] == SYMBOL:
                require(locate is None or locate == stock_locate, "SPY_LOCATE_CHANGED")
                locate = stock_locate
            if stock_locate != locate:
                continue
            if symbol_offset is not None:
                require(msg[symbol_offset:symbol_offset+8] == SYMBOL, "SPY_LOCATE_SYMBOL_MISMATCH")
            counts[kind.decode()] += 1
            if kind in (b"R", b"I", b"Q"):
                event = origin(number, received, session, start+offset, msg)
                if kind == b"R":
                    require(size == 39, "ITCH_DIRECTORY_LENGTH_INVALID")
                    directory.append({**event, "market_category": chr(msg[19]), "round_lot": integer(msg, 21, 25)})
                if kind == b"I" and msg[48:49] == b"O":
                    require(size == SIZES[kind], "ITCH_NOII_LENGTH_INVALID")
                    indications.append({**event, "indicative_price_usd": usd(integer(msg, 44, 48)),
                                        "paired_shares": integer(msg, 11, 19),
                                        "imbalance_shares": integer(msg, 19, 27),
                                        "imbalance_side": chr(msg[27]),
                                        "far_usd": usd(integer(msg, 36, 40)), "near_usd": usd(integer(msg, 40, 44))})
                continue
            if kind not in (b"A", b"F", b"E", b"C", b"X", b"D", b"U"):
                continue
            require(size == SIZES[kind], "ITCH_ORDER_LENGTH_INVALID")
            order_id = integer(msg, 11, 19)
            if kind in (b"A", b"F"):
                require(order_id not in book, "DUPLICATE_TRACKED_ORDER")
                q = integer(msg, 20, 24)
                book[order_id] = {"order_reference": order_id, "side": {b"B": "buy", b"S": "sell"}[msg[19:20]],
                                  "price_ticks": integer(msg, 32, 36), "original_shares": q,
                                  "remaining_shares": q, "added": origin(number, received, session, start+offset, msg)}
                continue
            old = book.get(order_id)
            if old is None:
                skipped += 1
                continue
            if order_id in wanted:
                for entry in snapshots.values():
                    for side, value in entry["best_among_tracked_only"].items():
                        if value and value["order_reference"] == order_id and "first_subsequent_change" not in value:
                            entry["best_among_tracked_only"][side] = {
                                **value, "first_subsequent_change": origin(number, received, session, start+offset, msg)}
            if kind == b"U":
                new_id = integer(msg, 19, 27)
                require(new_id not in book, "DUPLICATE_REPLACEMENT")
                del book[order_id]
                q = integer(msg, 27, 31)
                book[new_id] = {**old, "order_reference": new_id, "price_ticks": integer(msg, 31, 35),
                                "original_shares": q, "remaining_shares": q,
                                "added": origin(number, received, session, start+offset, msg)}
            elif kind == b"D":
                del book[order_id]
            else:
                remaining = old["remaining_shares"] - integer(msg, 19, 23)
                require(remaining >= 0, "TRACKED_ORDER_SHARES_NEGATIVE")
                if remaining:
                    book[order_id] = {**old, "remaining_shares": remaining}
                else:
                    del book[order_id]
        require(cursor == len(payload), "PCAP_MESSAGE_TAIL_INVALID")
    require(locate is not None and len(snapshots) == len(CUTOFFS) and previous < QUOTES_START,
            "INCOMPLETE_SPY_PREOPEN_WINDOW")
    for key, cutoff in CUTOFFS:
        prior = [event for event in indications if event["vendor_receive_ns"] < cutoff]
        snapshots[key]["last_visible_noii"] = prior[-1] if prior else None
        for side in snapshots[key]["best_among_tracked_only"].values():
            if side:
                require(side["added"]["event_ns"] <= side["added"]["vendor_receive_ns"] < cutoff,
                        "SPY_ORDER_NOT_OBSERVED_BY_CUTOFF")
    return {"scope": "local_demonstration_observed_tracked_orders_only", "symbol": "SPY", "venue": "XNAS",
            "stock_locate": locate,
            "captured_packets": number, "capture_first": stamp(first), "capture_last": stamp(previous),
            "message_counts": dict(sorted(counts.items())), "earlier_or_untracked_order_changes_ignored": skipped,
            "directory_rows": directory, "opening_indications": len(indications),
            "opening_cross_in_preopen_capture": False, "cuts": snapshots,
            "historical_project_intake_at": None, "historical_strategy_target_and_route": None,
            "cut_labels_are_observation_clocks_not_confirmed_spy_order_deadlines": True,
            "is_full_book_or_nbbo": False, "execution_eligible": False}


if __name__ == "__main__":
    with RECEIPT.open("rb") as raw:
        require(file_digest(raw, "sha256").hexdigest() ==
                "2d68f0443f1c0b5a0bb4b0ef00a95726dbc2d26baac4b4ad6d074b24ed318e1c", "PREOPEN_RECEIPT_MISMATCH")
    receipt = json.loads(RECEIPT.read_bytes())
    prior = receipt["payload"]
    require(SOURCE.name == prior["name"] and SOURCE.stat().st_size == prior["size"], "PCAP_FILE_MISMATCH")
    with SOURCE.open("rb") as payload:
        require(file_digest(payload, "sha256").hexdigest() == prior["sha256"], "PCAP_DIGEST_MISMATCH")
    with subprocess.Popen(["zstd", "-dc", str(SOURCE)], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        with closing(proc.stdout) as packets:
            result = scan(packets)
        require(proc.wait(timeout=20) == 0, proc.stderr.read().decode())
    receipt_path = RESEARCH / "wave12/pcap_capture.json"
    with receipt_path.open("rb") as raw:
        require(file_digest(raw, "sha256").hexdigest() ==
                "33cfeaf19dd7fcaf7a1fbe6f298be504cfef925820a21245ba9aa6e90c55d0ad", "OPENING_RECEIPT_MISMATCH")
    opening_receipt = json.loads(receipt_path.read_bytes())
    opening_path = RESEARCH / "wave12/public_xnas_prefix.zst"
    with opening_path.open("rb") as raw:
        require(opening_path.stat().st_size == opening_receipt["bytes"]
                and file_digest(raw, "sha256").hexdigest() == opening_receipt["sha256"], "OPENING_DIGEST_MISMATCH")
    inspect_opening.SYMBOL = SYMBOL
    with subprocess.Popen(["zstd", "-dc", str(opening_path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        with closing(proc.stdout) as packets:
            opening = inspect_opening.inspect(packets)
        error = proc.stderr.read().decode()
        code = proc.wait(timeout=20)
        require(code == 0 or (code == 1 and "premature end" in error.lower()), "OPENING_DECODER_FAILED")
    cross = {**opening["zm_opening_cross"], "symbol": "SPY"}
    require(cross["stock_locate"] == result["stock_locate"], "OPENING_SPY_LOCATE_DIFFERS")
    with IDENTITY.open("rb") as raw:
        require(file_digest(raw, "sha256").hexdigest() == IDENTITY_SHA, "SPY_IDENTITY_SOURCE_CHANGED")
    identity = json.loads(IDENTITY.read_bytes())["instrument"]
    require((identity["symbol"], identity["asset_class"], identity["currency"], identity["share_unit"]) ==
            ("SPY", "ETF", "USD", "one_fund_share"), "SPY_IDENTITY_SOURCE_MISMATCH")
    binding = {key: identity[key] for key in ("instrument_id", "isin", "listing_mic", "currency", "share_unit")}
    print(json.dumps({**result, "separate_etf_identity": {**binding, "source_sha256": IDENTITY_SHA},
                      "original_archive_payload": prior, "archive_received_in_2026": receipt["captured_at"],
                      "post_cutoff_opening_cross": cross, "opening_archive_received_in_2026": opening_receipt["captured_at"],
                      "opening_source_sha256": opening_receipt["sha256"], "opening_pcap_is_prefix": code == 1,
                      "matching_broken_trades_in_prefix": opening["matching_broken_trades_in_slice"]},
                     ensure_ascii=False, indent=2))
