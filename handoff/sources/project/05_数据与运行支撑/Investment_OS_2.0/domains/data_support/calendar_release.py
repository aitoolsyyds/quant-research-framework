"""Select a published extension of the existing XNYS cash-core calendar."""

from hashlib import sha256
import json
from pathlib import Path


RELEASE = Path(__file__).with_name("cash_core_calendar_release.json")
RELEASE_SHA = "1f0e8d4a164759b49a8be41800210619a0329e35f83c18c65c1120fdcb36b609"
BASE_VERSION = "XNYS-core-2026-12"


def active(base):
    try:
        raw = RELEASE.read_bytes()
    except FileNotFoundError:
        return None
    if sha256(raw).hexdigest() != RELEASE_SHA:
        raise ValueError("CASH_CORE_CALENDAR_RELEASE_HASH_MISMATCH")
    release = json.loads(raw)
    if release["schema"] != "05.xnys.cash_core_calendar_release.v1" or release["base_version"] != BASE_VERSION:
        raise ValueError("CASH_CORE_CALENDAR_RELEASE_SCOPE_MISMATCH")
    return release if release["base"] == base else None

