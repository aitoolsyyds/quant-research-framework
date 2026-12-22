"""Cross-check selected NOII and order records by packet number and original bytes."""
from hashlib import sha256
from pathlib import Path
from struct import Struct
import json
import subprocess


HERE = Path(__file__).resolve().parent
PACKET = Struct("<IIII")


def records(data):
    for label in ("before_moo", "research_cutoff", "before_loo"):
        obs = data["observations"][label]
        yield obs["last_visible_indication"], None
        row = obs["order_observation"]["best_among_tracked_only"]["sell"]
        yield row["added"], row
    for removal in data["research_sell_updates_before_loo"]:
        yield removal, None


def main():
    data = json.loads((HERE/"preopen.json").read_text())
    wanted = {}
    for event, side in records(data):
        wanted.setdefault(event["packet_index"], {})[event["sequence"]] = (event, side)
    totals = 0
    with subprocess.Popen(["zstd", "-dc", str(HERE/"ny4-xnas-tvitch-a-20230822T132000.pcap.zst")],
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as child:
        raw_file = child.stdout
        raw_file.read(24)
        for i in range(1, max(wanted)+1):
            sec, ns, length, _ = PACKET.unpack(raw_file.read(PACKET.size))
            packet = raw_file.read(length)
            if i not in wanted:
                continue
            mold = packet.index(b"000010059B") + 10
            seq = int.from_bytes(packet[mold:mold+8], "big")
            mold += 10
            while mold < len(packet) and wanted[i]:
                size = int.from_bytes(packet[mold:mold+2], "big")
                msg = packet[mold+2:mold+2+size]
                mold += size + 2
                if seq in wanted[i]:
                    event, side = wanted[i].pop(seq)
                    assert sec * 10**9 + ns == event["vendor_receive_ns"]
                    assert sha256(msg).hexdigest() == event["message_sha256"]
                    if event["message_type"] == "D":
                        assert msg[0] == ord("D")
                        assert int.from_bytes(msg[11:19], "big") == event["order_reference"]
                    elif side is None:
                        assert msg[0] == ord("I") and msg[28:36] == b"ZM      "
                        expected_ticks = int(event["current_reference_usd"].replace(".", ""))
                        assert int.from_bytes(msg[44:48], "big") == expected_ticks
                    else:
                        assert msg[0] in (ord("A"), ord("F")) and msg[19:20] == b"S"
                        assert msg[24:32] == b"ZM      " and int.from_bytes(msg[32:36], "big") == side["price_ticks"]
                        assert int.from_bytes(msg[20:24], "big") == side["original_shares"] >= side["remaining_shares"]
                    totals += 1
                seq += 1
        # This cross-check intentionally stops after the last selected on-wire packet.
        child.terminate()
    assert not any(wanted.values()) and totals == 6
    print(f"PASS: {totals} distinct native NOII, offer or deletion messages, original receive ns and SHA-256")


if __name__ == "__main__":
    main()
