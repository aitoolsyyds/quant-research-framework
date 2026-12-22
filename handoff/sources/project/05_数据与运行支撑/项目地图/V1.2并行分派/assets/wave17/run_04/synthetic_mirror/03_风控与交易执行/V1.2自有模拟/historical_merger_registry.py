"""Source-controlled admissions for the exact, reviewed 2021Q1 research seats."""
from pathlib import Path
import json

from paper_ledger import hash_body, require


MODEL = "frozen_slot_cash_merger_receivable"
REGISTRY = Path(__file__).with_name("historical_merger_registry.json")


def registered_run(run_id, config):
    """The adjacent source registry is owned by 03; neither CLI nor packet can select it."""
    entries = json.loads(REGISTRY.read_bytes())
    expected = entries.get(run_id)
    require(expected is not None
            and config.get("model_basis") == MODEL
            and (config.get("seat_sha256"), config.get("evidence_sha256"), hash_body(config))
            == (expected["seat_sha256"], expected["evidence_sha256"], expected["config_sha256"]),
            "CASH_MERGER_PACKET_NOT_REGISTERED")
    return expected


def registered_packet(packet):
    run_id = hash_body(packet)
    expected = registered_run(run_id, packet["config"])
    seat = packet["seat"]
    proof = packet["evidence"]
    require(expected["seat"] == [seat["score_month"], seat["security_id"]]
            and (hash_body(seat), hash_body(proof)) == (expected["seat_sha256"], expected["evidence_sha256"])
            and proof["usd_per_share"] == expected["gross_usd_per_share"],
            "CASH_MERGER_PACKET_NOT_REGISTERED")
    return expected
