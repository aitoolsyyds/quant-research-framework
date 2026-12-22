"""Validate the exact released 04 valuation rows without changing them."""

from decimal import Decimal, InvalidOperation

import pandas as pd
import pandera.pandas as pa

from domains.historical_performance.workspace_snapshot import SOURCE_BINDING, select_historical_workspace
from domains.user_config.store import EDITABLE, REQUIRED, PolicyError, clean_settings
from domains.user_config.validation_source import native_findings, selected_policy


def valid_decimal(value, minimum, strict=False):
    if not isinstance(value, str):
        return False
    try:
        number = Decimal(value)
    except InvalidOperation:
        return False
    return number.is_finite() and (number > minimum if strict else number >= minimum)


def ordered_valuations(frame):
    if frame.empty:
        return False
    times = pd.to_datetime(frame["at"], format="ISO8601", utc=True, errors="coerce")
    in_utc = frame["at"].str.endswith(("Z", "+00:00"), na=False).all()
    returns = frame["period_net_return_pct"]
    return (in_utc and times.notna().all() and times.is_monotonic_increasing and times.is_unique
            and pd.isna(returns.iloc[0]) and returns.iloc[1:].notna().all())


VALUATION_SCHEMA = pa.DataFrameSchema(
    {
        "at": pa.Column(str),
        "nav": pa.Column(str, checks=pa.Check(lambda value: valid_decimal(value, 0, strict=True), element_wise=True)),
        "period_net_return_pct": pa.Column(
            str, nullable=True, checks=pa.Check(lambda value: valid_decimal(value, -100), element_wise=True)
        ),
    },
    checks=pa.Check(ordered_valuations, name="ordered_utc_with_opening_baseline"),
    strict=True,
)


def validate_rows(valuations):
    try:
        return len(VALUATION_SCHEMA.validate(pd.DataFrame(valuations), lazy=True))
    except (pa.errors.SchemaError, pa.errors.SchemaErrors) as error:
        raise ValueError("PANDERA_VALUATION_SCHEMA_REJECTED") from error


def snapshot(_project, params):
    workspace = select_historical_workspace(params.get("as_of")).get("workspace")
    if workspace is None:
        raise ValueError("NATIVE_REPORT_NOT_YET_AVAILABLE")
    count = validate_rows(workspace["performance"]["valuations"])
    return {**{key: workspace[key] for key in SOURCE_BINDING}, "rows_validated": count,
            "validation_status": "accepted",
            "checks": ["strict_columns", "decimal_strings", "unique_ordered_utc", "opening_baseline"]}


def valid_policy_value(key, value):
    try:
        return clean_settings({key: value})[key] == value and (key != "currency" or value == "USD")
    except PolicyError:
        return False


def policy(_project, params, work):
    record, reference = selected_policy(work.parents[1], params)
    findings = native_findings(record)
    if record["status"] != "withdrawn":
        schema = pa.DataFrameSchema({
            key: pa.Column(nullable=key not in REQUIRED,
                           checks=pa.Check(lambda value, field=key: valid_policy_value(field, value),
                                           element_wise=True))
            for key in EDITABLE
        }, strict=True)
        frame = pd.DataFrame([{key: record.get(key) for key in EDITABLE}], dtype=object)
        try:
            schema.validate(frame, lazy=True)
        except (pa.errors.SchemaError, pa.errors.SchemaErrors):
            independently_rejected = True
        else:
            independently_rejected = False
        if independently_rejected != bool(findings):
            raise ValueError("PANDERA_POLICY_VALIDATION_DISAGREEMENT")
    return {"policy": reference, "findings": findings, "rows_checked": int(record["status"] != "withdrawn"),
            "configuration_changed": False, "validation_status": "rejected" if findings else "accepted"}
