"""Load the pinned original readback under the exact new Cross and daily/month roots."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType

HERE = Path(__file__).resolve().parent
PAIR = HERE.parent
TECHNICAL = PAIR.parent
LANES = TECHNICAL.parent
CROSS = LANES / "cross26/wave17_2017_00_after_daily_month_candidate/board_recovery_pair_bridge_candidate"
DAILY_MONTH = LANES / "monthly/daily_month_next_after_wave26_board_recovery"
DAILY_MONTH_RELEASE = DAILY_MONTH / "RETRY_RELEASE.json"
DONOR = PAIR / "after_cross2017_bridge_candidate/bridge.py"
DONOR_SHA = "29cf393930db29d90198f2f624690f7efd138a9ce1a45e10e76f6688fe18eed0"
CROSS_SOURCES = {
    CROSS / "managed.py": "c52cb0619fcc1723ff10a1a6972056e0d3c1e7be368b2853ba72082baf256af6",
    CROSS / "follow.py": "9414494d96c66043f838b9b83921d0cede5fa4b5a4cdde5c0f11d0324e94e85f",
    CROSS / "PREFLIGHT_RELEASE.json": "f63c50ab01b928eb6303392b321b8ed14c030b4d1a6d676f477062f8b2c64459",
    DAILY_MONTH_RELEASE: "d864453a072ec6447df21a4f326dda52d2d05959cd59808f0d1f79a6f60145a1",
}


def sealed(path, digest):
    raw = path.read_bytes()
    if path.resolve() != path or sha256(raw).hexdigest() != digest:
        raise ValueError("EXACT_NEW_TECH265_SCOPE_SOURCE_REQUIRED:" + str(path))
    return raw


def load(path, digest, name):
    raw = sealed(path, digest)
    module = ModuleType(name)
    module.__file__ = str(path)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


B = load(DONOR, DONOR_SHA, "_pinned_original_price265_cross_verifier")
Pending = B.Pending


class CrossReadback(B.Readback):
    def __init__(self, pair_sha=None):
        self.pair_sha = pair_sha
        sources = dict(CROSS_SOURCES)
        if pair_sha is not None:
            sources[HERE / "pair.py"] = pair_sha
        super().__init__(CROSS, B.OWNER, B.BOOKS, B.LOCK, HERE, B.NATIVE, sources, B.PROJECT)
        self.order = HERE / "lane2011" / B.ATTEMPT / "ORDER.json"

    def original_coordinates(self, proof, inode, pair_source):
        # The exact reused reader checks the original day/month post before the
        # Cross release. The new signed predecessor may also reflect a later
        # full-bucket formal event, which must not move the day/month post.
        event = proof["acceptance"].get("event")
        effective_floor = event["at"] if event else proof["closed_at"]
        adjusted = proof | {"closed_at": effective_floor}
        fields = super().original_coordinates(adjusted, inode, pair_source)
        predecessor = fields["pair_slot"]["predecessor"]
        B.need(predecessor["cross2017"] == authorization_fields(proof)
               and predecessor["formal_at"] == effective_floor
               and B.stamp(predecessor["daily_month_formal_at"]) <= B.stamp(proof["closed_at"]),
               "EXACT_NEW_CROSS_RELEASE_AND_FORMAL_CLOCK_REQUIRED_IN_BOTH_ORDERS")
        return fields


def authorization_fields(proof):
    names = ("final", "original_result", "actual_native_parent", "original_phases", "phase_exits",
             "same_inode_release", "closed_at", "completion")
    observed = proof["acceptance"]
    return {k: proof[k] for k in names} | {
        "scope": B.SCOPE, "segment": B.SEGMENT, "observed_acceptance": observed["status"],
        "keys": observed["keys"], "fixed_HELD_samples": observed["fixed_HELD_samples"],
        "full_bucket_year": observed["full_bucket_year_formally_accepted"],
        "whole_formal_event": observed.get("event"), "credit_added": 0,
    }


def bind_predecessor(daily):
    for path, digest in CROSS_SOURCES.items():
        sealed(path, digest)
    guard = CrossReadback()
    inode = B.lock_identity(B.LOCK)
    B.need(daily["lease"] == inode, "EXACT_NEW_DAILY_MONTH_AND_CROSS_SHARED_INODE_REQUIRED")
    proof = guard.cross_readback(inode)
    B.need(proof["original_daily_month_release"] == daily["paired_release"]
           and proof["original_daily_month_formal"] == daily["paired_formal"],
           "TECH265_MUST_FOLLOW_THE_SAME_NEW_DAILY_MONTH_AND_CROSS_CHAIN")
    B.timestamp_order(daily["formal_at"], proof["closed_at"])
    event = proof["acceptance"].get("event")
    effective_floor = event["at"] if event else proof["closed_at"]
    return daily | {"daily_month_formal_at": daily["formal_at"], "formal_at": effective_floor,
                    "cross2017": authorization_fields(proof)}
