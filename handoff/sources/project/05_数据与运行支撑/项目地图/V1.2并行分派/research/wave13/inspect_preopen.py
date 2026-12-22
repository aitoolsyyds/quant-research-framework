"""Extract ZM's original pre-open indications and visible order witnesses from a public capture."""
from collections import Counter
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from subprocess import PIPE, Popen
import sys


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave12"))
from inspect_opening import integer, iter_packets, MIDNIGHT, NSEC, QUOTES_START, require, stamp

SYMBOL = b"ZM      "
LOCATE = 11297
MOO = QUOTES_START - 120 * NSEC
LOO = QUOTES_START - 30 * NSEC
WINDOW_START = QUOTES_START - 600 * NSEC
RESEARCH_NS = LOO - NSEC // 2
CUTOFFS = (("before_moo", MOO), ("research_cutoff", RESEARCH_NS), ("before_loo", LOO))
SIZES = {b"A": 36, b"F": 40, b"E": 31, b"C": 36, b"X": 23, b"D": 19, b"U": 35, b"I": 50, b"H": 25}


def usd(ticks):
    return f"{Decimal(ticks) / 10000:.4f}" if ticks else None


def origin(packet, received, session, sequence, msg):
    event = MIDNIGHT + integer(msg, 5, 11)
    return {"event_ns": event, "vendor_receive_ns": received, "exchange_event_at": stamp(event),
            "vendor_receive_at": stamp(received), "feed_session": session, "sequence": sequence,
            "packet_index": packet, "message_type": msg[:1].decode(), "message_sha256": sha256(msg).hexdigest()}


def order_snapshot(book, cutoff):
    samples = {"buy": None, "sell": None}
    for side in ("buy", "sell"):
        visible = [row for row in book.values() if row["side"] == side]
        if not visible:
            continue
        best = min(visible, key=lambda row: (
            row["price_ticks"] if side == "sell" else -row["price_ticks"], -row["added"]["vendor_receive_ns"]
        ))
        samples[side] = {**best, "price_usd": usd(best["price_ticks"])}
    return {"cutoff_at": stamp(cutoff), "tracked_order_count": len(book),
            "best_among_tracked_only": samples, "is_full_book_or_nbbo": False}


def scan(stream):
    counts, gaps, expected, book = Counter(), [], {}, {}
    indications, actions, snapshots = [], [], {}
    observed_order = None
    later_updates = []
    capture_start = last_received = 0
    for packet, received, session, start, count, payload in iter_packets(stream):
        require(received >= last_received, "Capture time moved backwards")
        if not capture_start:
            capture_start = received
        last_received = received
        for label, cutoff in CUTOFFS:
            if received >= cutoff and label not in snapshots:
                snapshots[label] = order_snapshot(book, cutoff)
                if label == "research_cutoff":
                    witness = snapshots[label]["best_among_tracked_only"]["sell"]
                    observed_order = witness["order_reference"] if witness else None
        if not count or count == 0xFFFF:
            continue
        if session in expected and start != expected[session]:
            gaps.append([session, expected[session], start])
        expected[session] = start + count
        cursor = 20
        for offset in range(count):
            size = integer(payload, cursor, cursor+2)
            msg = payload[cursor+2:cursor+2+size]
            require(size >= 11 and len(msg) == size, "Bad MoldUDP64 block")
            cursor += 2 + size
            if integer(msg, 1, 3) != LOCATE:
                continue
            kind = msg[:1]
            counts[kind.decode()] += 1
            if kind not in SIZES:
                continue
            require(len(msg) == SIZES[kind], "Unexpected ITCH length")
            sequence = start + offset
            if kind == b"I":
                require(msg[28:36] == SYMBOL, "NOII symbol mismatch")
                if msg[48:49] == b"O":
                    indications.append({**origin(packet, received, session, sequence, msg),
                                        "stock_locate": LOCATE, "cross_type": "O",
                                        "paired_shares": integer(msg, 11, 19), "unpaired_shares": integer(msg, 19, 27),
                                        "imbalance_side": chr(msg[27]), "far_usd": usd(integer(msg, 36, 40)),
                                        "near_usd": usd(integer(msg, 40, 44)),
                                        "current_reference_usd": usd(integer(msg, 44, 48))})
                continue
            if kind == b"H":
                require(msg[11:19] == SYMBOL, "Trading Action symbol mismatch")
                actions.append({**origin(packet, received, session, sequence, msg), "state": chr(msg[19])})
                continue
            order_id = integer(msg, 11, 19)
            if kind in (b"A", b"F"):
                require(msg[24:32] == SYMBOL and order_id not in book, "Order identity mismatch")
                initial_shares = integer(msg, 20, 24)
                book[order_id] = {"order_reference": order_id, "side": {b"B": "buy", b"S": "sell"}[msg[19:20]],
                                  "price_ticks": integer(msg, 32, 36), "original_shares": initial_shares, "remaining_shares": initial_shares,
                                  "added": origin(packet, received, session, sequence, msg), "reduction_count": 0}
                continue
            if order_id not in book:
                # Earlier resting adds are outside the sampled start, so never infer their size.
                continue
            row = book[order_id]
            if order_id == observed_order and received < LOO:
                later_updates.append({
                    **origin(packet, received, session, sequence, msg), "order_reference": order_id,
                    "before_shares": row["remaining_shares"],
                    "removed_shares": integer(msg, 19, 23) if kind in (b"E", b"C", b"X") else row["remaining_shares"],
                })
            if kind == b"U":
                replacement = integer(msg, 19, 27)
                require(replacement not in book, "Duplicate replacement reference")
                del book[order_id]
                book[replacement] = {**row, "order_reference": replacement, "price_ticks": integer(msg, 31, 35),
                                     "original_shares": integer(msg, 27, 31), "remaining_shares": integer(msg, 27, 31), "reduction_count": 0,
                                     "added": origin(packet, received, session, sequence, msg)}
            elif kind == b"D":
                del book[order_id]
            else:
                shares = row["remaining_shares"] - integer(msg, 19, 23)
                require(shares >= 0, "Tracked order overdrawn")
                if shares:
                    book[order_id] = {**row, "remaining_shares": shares, "reduction_count": row["reduction_count"] + 1}
                else:
                    del book[order_id]
        require(cursor == len(payload), "MoldUDP64 tail bytes")
    require(WINDOW_START <= capture_start < MOO < LOO < last_received < QUOTES_START and not gaps,
            "Capture must span both cutoffs with continuous sequence")
    require(all(row["event_ns"] <= row["vendor_receive_ns"] for row in indications), "NOII receipt before event")
    stages = {}
    for label, cutoff in CUTOFFS:
        observations = [row for row in indications if row["vendor_receive_ns"] < cutoff]
        require(observations, "No indication known at a tested cutoff")
        stages[label] = {"last_visible_indication": observations[-1], "order_observation": snapshots[label]}
    return {"status": "PASS_NATIVE_PREOPEN_RESEARCH_ONLY", "capture_first_at": stamp(capture_start),
            "capture_last_at": stamp(last_received), "packets": packet, "stock_locate": LOCATE,
            "mold_gap_count": len(gaps), "zm_message_counts": dict(counts), "zm_open_noii": indications,
            "zm_trading_action_changes": actions, "observations": stages,
            "research_sell_updates_before_loo": later_updates,
            "research_limits": ["NOII is an indication only", "Tracked order observations omit earlier resting adds",
                                "Project 2023 receive time and production entitlement are unknown"]}


def main():
    evidence = json.loads((HERE/"zip_preopen.json").read_text())["payload"]
    source = HERE/evidence["name"]
    require(source.stat().st_size == evidence["size"], "PCAP size mismatch")
    with source.open("rb") as handle:
        require(sha256(handle.read()).hexdigest() == evidence["sha256"], "PCAP hash mismatch")
    with Popen(["zstd", "-dc", str(source)], stdout=PIPE, stderr=PIPE) as proc:
        with closing(proc.stdout) as output:
            result = scan(output)
        require(proc.wait(timeout=20) == 0, proc.stderr.read().decode())
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
