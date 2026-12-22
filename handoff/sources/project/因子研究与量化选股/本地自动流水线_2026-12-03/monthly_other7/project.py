"""Use existing V16 monthly and D74 daily carriers without choosing a roster."""
from datetime import date, datetime

from common import require
from supply import bound, price_cell, volume_cell


def day(value):
    return value.isoformat() if type(value) is date else date.fromisoformat(value).isoformat()


def clock_text(value):
    return value.isoformat() if isinstance(value, datetime) else value


def source_native(security_id, native):
    require(type(native) is int and native > 0, "POSITIVE_CARRIER_NATIVE")
    require(security_id in (f"SHARADAR:{native}", f"ARTIFICIAL:{native:02d}"), "CARRIER_NATIVE_DIFF")


def v16_terminal(security_id, calendar, row, *, complete, coverage_locator, part_sha256):
    """Map V16 last observed endpoint only if the source certifies it was the terminal session."""
    observation = None
    month = calendar["month"]
    if row is not None:
        source_native(security_id, row["permaticker"])
        observed = day(row["last_observed_date"])
        final = row["last_price_is_calendar_final_session"]
        require(row["month"].replace("-", "") == month and observed[:7].replace("-", "") == month
                and type(final) is bool and (observed == calendar["sessions"][-1]) == final
                and observed <= calendar["sessions"][-1], "V16_STRICT_TERMINAL_FLAG_DIFF")
        if final:
            ordinal = row["endpoint_source_row_id"]
            require(type(ordinal) is int and ordinal >= 0, "V16_ENDPOINT_ORDINAL")
            observation = dict(date=observed, value=row["last_observed_closeadj"],
                               model_at=clock_text(row["assumed_available_at"]),
                               issue_mask=row["endpoint_field_issue_mask"],
                               source_locator=f"{bound(part_sha256)}:original-row:{ordinal}")
    return price_cell(security_id,month,calendar,observation,complete=complete,
                      coverage_locator=coverage_locator)


def d74_volume(strict_volume, security_id, calendar, rows, *, complete, coverage_locator, cutoff):
    """Pass validated native source coordinates and only the model clock to C86/D67."""
    leaves = []
    for row in rows:
        source_native(security_id,row["native_security_id"])
        ids = [row[k] for k in ("source_namespace_id","carrier_row_group","carrier_physical_ordinal","source_row_id")]
        require(all(type(x) is int and x >= 0 for x in ids) and ids[0] in {1,2}, "D74_COORDINATE_DOMAIN")
        part = bound(row["part_sha256"])
        locator = f"{part}:ns:{ids[0]}:rg:{ids[1]}:ordinal:{ids[2]}:original-row:{ids[3]}"
        leaves.append(dict(date=day(row["date"]), volume=row["volume"],
                           assumed_available_at=clock_text(row["assumed_available_at"]),
                           available_at=row["available_at"],published_at=row["published_at"],
                           source_row_id=locator,field_issue_mask=row["field_issue_mask"]))
    return volume_cell(strict_volume,security_id,calendar["month"],calendar,leaves,
                       complete=complete,coverage_locator=coverage_locator,cutoff=cutoff)
