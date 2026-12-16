"""Read the exact saved policy submitted for independent validation."""

import re

from .store import EDITABLE, REQUIRED, PolicyError, SimulationPolicies, clean_settings, document, strategy_key


POLICY_ID = re.compile(r"policy-[a-f0-9]{32}")


def selected_policy(jobs_root, params):
    scope = strategy_key(params["strategy"])
    identifier = params["source_config_id"]
    if not isinstance(identifier, str) or not POLICY_ID.fullmatch(identifier):
        raise ValueError("INVALID_POLICY_VALIDATION_SOURCE")
    database = jobs_root.parent / "policies.sqlite3"
    if not database.is_file() or database.is_symlink():
        raise ValueError("POLICY_VALIDATION_STORE_UNAVAILABLE")
    versions = SimulationPolicies(database).state(scope)["versions"]
    record = next((record for record in versions if record["config_id"] == identifier), None)
    if record is None:
        raise ValueError("POLICY_VALIDATION_SOURCE_UNAVAILABLE")
    reference = {key: record[key] for key in ("account_id", "strategy_id", "mode", "config_id", "saved_at", "status")}
    reference["config_sha256"] = document(record)[1]
    return record, reference


def native_findings(record):
    if record["status"] == "withdrawn":
        return [{"field": "status", "reason": "POLICY_WITHDRAWN"}]
    findings = []
    for key in EDITABLE:
        value = record.get(key)
        if value is None:
            if key in REQUIRED:
                findings.append({"field": key, "reason": "REQUIRED_FIELDS_MISSING"})
            continue
        try:
            if clean_settings({key: value})[key] != value:
                findings.append({"field": key, "reason": "NON_CANONICAL_POLICY_FIELD"})
        except PolicyError as error:
            findings.append({"field": key, "reason": error.code})
    if record.get("currency") is not None and record["currency"] != "USD":
        findings.append({"field": "currency", "reason": "SIMULATION_CURRENCY_UNSUPPORTED"})
    return findings
