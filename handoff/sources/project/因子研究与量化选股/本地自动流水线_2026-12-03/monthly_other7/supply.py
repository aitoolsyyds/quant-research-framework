"""One own-month rank pool and a separate output subset. Shared compact monthly supply."""
from datetime import date, datetime
from functools import lru_cache
import math
import re

from common import HERE, MIB, VERSION, doc, frozen_module, read, require


KNOWN = {"VALID", "SOURCE_NULL", "KNOWN_DOMAIN_INVALID"}
FIELDS = {"price_index": "VENDOR_ADJUSTED_PRICE_INDEX",
          "monthly_volume": "SNAPSHOT_SPLIT_SHARES_MONTHSUM"}
PRICE_MASK = 800
VOLUME_MASK = 784


def clock(value):
    require(type(value) is str, "EXPLICIT_MODEL_CLOCK")
    parsed = datetime.fromisoformat(value)
    require(parsed.utcoffset() is not None, "AWARE_MODEL_CLOCK")
    return parsed


def month_number(value):
    require(type(value) is str and re.fullmatch(r"[0-9]{6}", value), "CALENDAR_MONTH_FORMAT")
    day = date(int(value[:4]), int(value[4:]), 1)
    return day.year * 12 + day.month - 1


def exact(row, fields):
    require(type(row) is dict and set(row) == set(fields.split()), "EXACT_PACKET_FIELDS:" + fields)


def bound(value):
    require(type(value) is str and bool(value), "SOURCE_LOCATOR_REQUIRED")
    return value


def price_cell(native, month, calendar, observation, *, complete, coverage_locator):
    """Project one strict terminal-session index price. Missing earlier days do not supply it."""
    state, reason, at, value = "HELD", "UNPROVED_TERMINAL_SESSION_COVERAGE", None, None
    locator = bound(coverage_locator)
    require(type(complete) is bool, "EXPLICIT_PRICE_COVERAGE")
    if complete:
        state, reason, at = "SOURCE_NULL", "NO_TERMINAL_SESSION_OBSERVATION", calendar["input_ready_at"]
        if observation is not None:
            exact(observation, "date value model_at issue_mask source_locator")
            require(observation["date"] == calendar["sessions"][-1], "EXACT_TERMINAL_SESSION")
            locator = bound(observation["source_locator"])
            at = observation["model_at"]
            mask, raw = observation["issue_mask"], observation["value"]
            require(type(mask) is int and mask >= 0, "PRICE_ISSUE_MASK")
            valid = type(raw) in (float, int) and math.isfinite(raw) and raw > 0 and not mask & PRICE_MASK
            state, reason, value = ("VALID", "VALID_STRICT_ENDPOINT", float(raw)) if valid else (
                "KNOWN_DOMAIN_INVALID", "INVALID_TERMINAL_INDEX_PRICE", None)
            if at is None:
                state, reason, value = "HELD", "UNKNOWN_TERMINAL_SESSION_CLOCK", None
    return dict(native=native, month=month, field="price_index", unit=FIELDS["price_index"],
                value=value, state=state, reason=reason, model_at=at,
                source_locator=locator, coverage_locator=coverage_locator, leaves=[])


def volume_cell(strict_volume, native, month, calendar, rows, *, complete, coverage_locator, cutoff):
    """Apply D67's strict XNYS session-census aggregation and quality rule."""
    bound(coverage_locator)
    require(type(complete) is bool, "EXPLICIT_VOLUME_COVERAGE")
    for row in rows:
        exact(row, "date volume assumed_available_at available_at published_at source_row_id field_issue_mask")
        require(row["date"].replace("-", "")[:6] == month, "VOLUME_LEAF_OUTSIDE_MONTH")
        bound(row["source_row_id"])
    result = strict_volume(rows, calendar["sessions"], full_coverage=complete, cutoff=cutoff)
    at = result["model_at"]
    if result["state"] in KNOWN:
        at = max(at, clock(calendar["input_ready_at"])) if at else clock(calendar["input_ready_at"])
    return dict(native=native, month=month, field="monthly_volume", unit=FIELDS["monthly_volume"],
                value=result["value"], state=result["state"], reason=result["reason"],
                model_at=at.isoformat() if at else None, source_locator=coverage_locator,
                coverage_locator=coverage_locator, leaves=result["locators"])


@lru_cache(maxsize=1)
def frozen_operators():
    _, pins = doc(HERE / "frozen_dependencies.json", 4 * MIB)
    for pin in pins["support"]:
        require(read(pin["path"], 8 * MIB)[0] == pin, "FROZEN_PUBLIC_SUPPORT_DRIFT")
    overlay = frozen_module("_monthly_other7_c38", pins["c38"])
    runtime = frozen_module("_monthly_other7_c47", pins["c47"])
    supply = frozen_module("_monthly_other7_c86", pins["c86"])
    return overlay.frozen, runtime, supply


def window(field, target):
    t = month_number(target)
    return ({t - k for k in (*range(1, 7), *range(13, 38))}
            if field == "price_index" else {t - k for k in range(6)})


class PreparedMonth:
    def __init__(self, packet):
        exact(packet, "version origin snapshot_id calendar_id calendar schedule reference cells counts")
        self.origin = packet["origin"]
        require(packet["version"] == VERSION and self.origin in {"ARTIFICIAL", "REAL_PREPARED"},
                "EXACT_MONTH_SUPPLY_VERSION_AND_ORIGIN")
        native_re = (r"ARTIFICIAL:[A-Za-z0-9_]+" if self.origin == "ARTIFICIAL" else r"SHARADAR:[1-9][0-9]*")
        prefix = "ARTIFICIAL_" if self.origin == "ARTIFICIAL" else "SHARADAR_"
        require(all(type(packet[k]) is str and packet[k].startswith(prefix) for k in ["snapshot_id", "calendar_id"]),
                "SNAPSHOT_CALENDAR_ORIGIN")

        def members(items, limit=10000):
            require(type(items) is list and len(items) <= limit and len(set(items)) == len(items)
                    and all(type(x) is str and re.fullmatch(native_re, x) for x in items), "EXACT_UNIQUE_NATIVE_IDS")
            return items

        self.cal = packet["calendar"]
        require(type(self.cal) is list and len(self.cal) == 38, "EXACT_38_MONTH_CALENDAR_WINDOW")
        self.months = {}
        prior = None
        for index, node in enumerate(self.cal):
            exact(node, "month sessions close_at input_ready_at calendar_locator")
            mid = month_number(node["month"])
            dates = node["sessions"]
            require(type(dates) is list and 0 < len(dates) <= 31 and dates == sorted(set(dates))
                    and all(date.fromisoformat(d).isoformat() == d and d[:7].replace("-", "") == node["month"]
                            for d in dates), "MONTH_SESSION_CENSUS")
            closing, ready = clock(node["close_at"]), clock(node["input_ready_at"])
            require(closing.date().isoformat() == dates[-1] and closing < ready
                    and (prior is None or (mid, closing) > (prior[0], prior[1]))
                    and (prior is None or (mid == prior[0] + 1 and closing >= prior[2])),
                    "UNCOMPRESSED_MONTH_AND_STRICT_READY_CLOCK")
            bound(node["calendar_locator"])
            self.months[node["month"]] = index
            prior = mid, closing, ready

        self.schedule = packet["schedule"]
        exact(self.schedule, "month signal_model_at output_ids eligibility_model_at output_pool_locator")
        self.target = self.cal[-1]["month"]
        self.signal = clock(self.schedule["signal_model_at"])
        self.output_clock = clock(self.schedule["eligibility_model_at"])
        require(self.schedule["month"] == self.target
                and clock(self.cal[-1]["input_ready_at"]) <= self.signal
                and clock(self.cal[-1]["close_at"]) <= self.output_clock <= self.signal, "OUTPUT_SCHEDULE_ASOF")
        if self.origin == "REAL_PREPARED":
            require("201001" <= self.target <= "202512", "REAL_MONTH_AXIS_SCOPE")
        bound(self.schedule["output_pool_locator"])
        self.output_ids = members(self.schedule["output_ids"])
        self.output_id_set = set(self.output_ids)
        require(bool(self.output_ids), "NONEMPTY_OUTPUT_SCOPE")

        self.reference = packet["reference"]
        exact(self.reference, "month members expected_members unknown_candidates known_at complete locator")
        self.roster = members(self.reference["members"])
        expected = members(self.reference["expected_members"])
        unknown = members(self.reference["unknown_candidates"])
        require(self.reference["month"] == self.target and type(self.reference["complete"]) is bool
                and set(self.roster) <= set(expected) and not set(self.roster) & set(unknown),
                "OWN_MONTH_REFERENCE_ROSTER")
        self.reference_clock = None if self.reference["known_at"] is None else clock(self.reference["known_at"])
        if self.reference_clock is not None:
            require(clock(self.cal[-1]["close_at"]) <= self.reference_clock, "REFERENCE_CLOCK_BEFORE_OWN_MONTH_CLOSE")
        bound(self.reference["locator"])
        self.complete_reference = self.reference["complete"] and bool(expected) and set(self.roster) == set(expected) and not unknown

        self.ids = list(dict.fromkeys(self.roster + self.output_ids))
        self.dto = {"pools": [{"members": []} for _ in self.cal[:-1]] + [self.reference]}
        rosters = set(self.roster)
        windows = {field: window(field, self.target) for field in FIELDS}
        self.cells = {}
        require(type(packet["cells"]) is list and len(packet["cells"]) <= len(rosters) * 37, "MONTH_CELL_CAP")
        for row in packet["cells"]:
            exact(row, "native month field unit value state reason model_at source_locator coverage_locator leaves")
            key = row["native"], row["month"], row["field"]
            field = row["field"]
            require(row["native"] in rosters and row["month"] in self.months and field in windows
                    and month_number(row["month"]) in windows[field] and key not in self.cells,
                    "UNIQUE_REQUIRED_MONTH_CELL")
            require(row["unit"] == FIELDS[field], "MONTH_FIELD_UNIT")
            require(row["state"] in KNOWN | {"HELD"} and (row["value"] is not None) == (row["state"] == "VALID"),
                    "MONTH_FIELD_STATE_VALUE")
            if row["state"] == "VALID":
                raw = row["value"]
                require(type(raw) in {int, float} and math.isfinite(raw) and raw >= 0
                        and (field == "monthly_volume" or raw > 0), "MONTH_FIELD_VALUE_DOMAIN")
            if row["model_at"] is not None:
                clock(row["model_at"])
            require(type(row["leaves"]) is list and len(row["leaves"]) <= 31
                    and (field != "price_index" or not row["leaves"]), "DIRECT_LEAF_SOURCE_LOCATORS")
            for item in (row["reason"], row["source_locator"], row["coverage_locator"], *row["leaves"]):
                bound(item)
            require(len(row["leaves"]) == len(set(row["leaves"])), "UNIQUE_LEAF_SOURCE_LOCATORS")
            self.cells[key] = row

        self.counts = {}
        require(type(packet["counts"]) is list and len(packet["counts"]) <= len(self.output_ids), "MONTH_COUNT_CAP")
        for row in packet["counts"]:
            exact(row, "native month lower upper model_at locator")
            p, low, high = row["native"], row["lower"], row["upper"]
            require(p in self.output_id_set and row["month"] == self.target and p not in self.counts,
                    "UNIQUE_TARGET_OBSERVED_COUNT")
            require(all(x is None or (type(x) is int and x >= 0) for x in (low, high))
                    and (low is None or high is None or low <= high), "OBSERVED_COUNT_BOUNDS_NOT_IPO")
            if row["model_at"] is not None:
                clock(row["model_at"])
            bound(row["locator"])
            self.counts[p] = row
