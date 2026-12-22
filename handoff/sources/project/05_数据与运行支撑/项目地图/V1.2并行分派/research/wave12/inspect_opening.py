"""Read the bounded public Nasdaq ITCH sample; do not produce a trading target."""
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from struct import Struct, unpack_from
from subprocess import PIPE, Popen
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
DAY = datetime(2023, 8, 22, tzinfo=ZoneInfo("America/New_York"))
NSEC = 10**9
MIDNIGHT = int(DAY.timestamp()) * NSEC
QUOTES_START = int(DAY.replace(hour=9, minute=30).timestamp()) * NSEC
SYMBOL = b"ZM      "
PCAP_PACKET = Struct("<IIII")
MOLD_HEADER = Struct(">10sQH")
ETH_VLAN = (0x8100, 0x88A8)
VARIANTS = {
    b"Q": 40,
    b"R": 39,
    b"H": 25,
    b"B": 19,
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def integer(data, start, stop):
    return int.from_bytes(data[start:stop], "big")


def stamp(ns):
    seconds, nanos = divmod(ns, NSEC)
    return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S") + f".{nanos:09d}Z"


def packet_payload(frame):
    protocol = integer(frame, 12, 14)
    ip_at = 14
    while protocol in ETH_VLAN:
        protocol = integer(frame, ip_at + 2, ip_at + 4)
        ip_at += 4
    require(protocol == 0x0800 and frame[ip_at] >> 4 == 4 and frame[ip_at+9] == 17, "Expected IPv4 UDP feed")
    ip_len = integer(frame, ip_at + 2, ip_at + 4)
    udp_at = ip_at + 4 * (frame[ip_at] & 15)
    udp_len = integer(frame, udp_at + 4, udp_at + 6)
    require(not (integer(frame, ip_at + 6, ip_at + 8) & 0x3fff)
            and udp_at + udp_len == ip_at + ip_len <= len(frame), "Fragment or truncated UDP packet")
    return frame[udp_at + 8: udp_at + udp_len]


def iter_packets(stream):
    pcap = stream.read(24)
    require(pcap[:8] == bytes.fromhex("4d3cb2a102000400") and unpack_from("<I", pcap, 20)[0] == 1,
            "Expected little-endian PCAP ns and Ethernet link type")
    index = 0
    while head := stream.read(16):
        if len(head) < 16:
            break
        sec, nsec, length, wire = PCAP_PACKET.unpack(head)
        require(0 <= nsec < NSEC and 14 <= length == wire <= 65535, "Invalid complete packet header")
        frame = stream.read(length)
        if len(frame) != length:
            break
        index += 1
        payload = packet_payload(frame)
        session, seq, count = MOLD_HEADER.unpack_from(payload)
        require(count != 0xFFFF or len(payload) == 20, "Unexpected end-session payload")
        yield index, sec * NSEC + nsec, session.decode("ascii"), seq, count, payload


def inspect(stream):
    expected = {}
    gaps = []
    matches = []
    status = []
    directory = []
    broken = []
    counts = Counter()
    previous = 0
    for packet, received, session, start, count, payload in iter_packets(stream):
        require(received >= previous, "Capture clock reordered")
        if not previous:
            capture_start = received
        previous = received
        if not count or count == 0xFFFF:
            continue
        if session in expected and start != expected[session]:
            gaps.append((packet, session, expected[session], start))
        expected[session] = start + count
        cursor = 20
        for offset in range(count):
            length = integer(payload, cursor, cursor+2)
            message = payload[cursor+2:cursor+length+2]
            require(length >= 11 and len(message) == length, "Mold block length invalid")
            cursor += 2 + length
            kind = message[:1]
            counts[kind.decode("ascii")] += 1
            if kind not in VARIANTS:
                continue
            require(len(message) == VARIANTS[kind], "ITCH message length invalid")
            symbol_offset = 19 if kind == b"Q" else 11
            if kind != b"B" and message[symbol_offset:symbol_offset+8] != SYMBOL:
                continue
            event = MIDNIGHT + integer(message, 5, 11)
            common = {
                "message_type": kind.decode(), "exchange_event_utc": stamp(event),
                "vendor_receive_utc": stamp(received), "event_to_vendor_ns": received-event,
                "mold_session": session, "mold_sequence": start+offset, "capture_packet_index": packet,
                "stock_locate": integer(message, 1, 3), "itch_tracking_number": integer(message, 3, 5),
                "itch_message_sha256": sha256(message).hexdigest(),
            }
            if kind == b"Q" and message[19:27] == SYMBOL:
                price_ticks = integer(message, 27, 31)
                matches.append({**common, "symbol": "ZM", "venue_mic": "XNAS",
                                "exchange_event_unix_ns": event, "vendor_receive_unix_ns": received,
                                "matched_shares": integer(message, 11, 19), "price_usd": f"{Decimal(price_ticks)/10000:.4f}",
                                "match_number": integer(message, 31, 39), "cross_type": chr(message[39])})
            elif kind == b"H":
                status.append({**common, "state": chr(message[19]), "reason": message[21:25].decode().strip()})
            elif kind == b"R":
                directory.append({**common, "market_category": chr(message[19]), "round_lot_size": integer(message, 21, 25)})
            elif kind == b"B":
                broken.append({**common, "match_number": integer(message, 11, 19)})
        require(cursor == len(payload), "Unparsed bytes in Mold data packet")
    selected, = [match for match in matches if match["cross_type"] == "O"]
    require(QUOTES_START <= selected["exchange_event_unix_ns"] <= selected["vendor_receive_unix_ns"] <= previous,
            "Opening event and capture are out of sequence")
    require(selected["matched_shares"] > 0 and Decimal(selected["price_usd"]) > 0, "Empty opening cross")
    require(not gaps, f"Missing or reordered Mold data: {gaps[:3]}")
    breaks = [row for row in broken if row["match_number"] == selected["match_number"]]
    return {
        "status": "PASS_NATIVE_OPENING_CAPTURE_RESEARCH_ONLY",
        "session_date": DAY.date().isoformat(),
        "capture_first_utc": stamp(capture_start), "capture_last_complete_packet_utc": stamp(previous),
        "complete_packets": packet, "messages_by_type": dict(sorted(counts.items())), "mold_gaps": len(gaps),
        "zm_opening_cross": selected, "zm_native_trading_actions": status,
        "zm_native_stock_directory": directory, "matching_broken_trades_in_slice": breaks,
        "full_day_bust_status": None, "historical_project_receive_at": None,
        "source_scope": "Only complete packets in a bounded anonymous sample prefix. Initial daily directory/status and later corrections require separate evidence.",
    }


def main():
    source_path = HERE / "public_xnas_prefix.zst"
    receipt = json.loads((HERE / "pcap_capture.json").read_text())
    raw = source_path.read_bytes()
    require(len(raw) == receipt["bytes"] and sha256(raw).hexdigest() == receipt["sha256"],
            "Source hash or bytes differ")
    with Popen(["zstd", "-dc", str(source_path)], stdout=PIPE, stderr=PIPE) as download:
        decoded = inspect(download.stdout)
        stderr = download.stderr.read().decode()
        code = download.wait()
    require(code == 0 or (code == 1 and "premature end" in stderr.lower()),
            f"Unexpected decoder exit: {stderr}")
    decoded.update(truncated_zstd_exit=code, integrity=receipt["sha256"])
    print(json.dumps(decoded, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
