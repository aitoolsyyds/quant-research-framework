"""Apply the project's 25 current definitions using tracked native contexts."""

from copy import deepcopy
from types import SimpleNamespace

PRICE_PREFIXES = ("FORMULAIC101:", "QLIB::", "TALIB::")
REFERENCE_ID = "JKP153:prc_highprc_252d"
KNOWN_NULL = {"SOURCE_DEFINED_NULL", "MISSING_REQUIRED_ENDPOINT", "MISSING_REQUIRED_COMPLETE_SPAN",
              "INSUFFICIENT_MINIMUM_HISTORY"}


def status(value):
    if value.get("status") is not None:
        return value["status"]
    return "FINITE" if value.get("raw") is not None else "SOURCE_NULL"


def numeric_price_correction(current, source_id, objects, request):
    context = objects["context"]
    if len(context.x["schedules"]) != 1:
        raise ValueError("exactly one schedule per calculation request")
    schedule = context.x["schedules"][0]
    if set(schedule["output_ids"]) != set(request["security_ids"]):
        raise ValueError("correction price scope does not match the request")
    for security in request["security_ids"]:
        context.reset(security, schedule)
        corrected = current.calculate_corrected(source_id, context)
        state = status(corrected)
        yield {
            "security_id": security, "raw": corrected["raw"] if state == "FINITE" else None, "status": state,
            "reason": corrected.get("reason", "VALUE"), "project_version": corrected["project_version"],
            "latest_input_available_at": context.latest.isoformat() if context.latest else None,
            "dependency_locators": list(context.refs.values()),
        }


class AnnualValues:
    """Expose the exact annual carry-to-month fields used by the four OSAP corrections."""

    def __init__(self, context, base, target, selected, signal):
        self.context = context
        self.base = base
        self.target = target
        self.selected = selected
        self.signal = signal
        self.used = []

    def value(self, field, lag=0):
        month = self.target - lag
        candidates = [r for r in self.context.catalog
                      if r["dimension"] == "ARY" and 6 <= month - self.base.month(r["reportperiod"]) <= 17]
        if not candidates:
            raise ValueError("UNVERIFIED_ANNUAL_CARRY")
        report = max(candidates, key=lambda r: r["reportperiod"])
        key = report["reportperiod"]
        cell = self.context.cells(self.selected["ARY", key], "ARY", key, [field],
                                  anchor=self.base.month(key) + 6)[field]
        self.used.extend(cell["refs"])
        for reference in cell["refs"]:
            for name in ("native_assumed_available_at", "model_anchor_next_session_close"):
                if not reference.get(name) or self.base.aware(reference[name]) > self.signal:
                    raise ValueError("REQUIRED_EFFECTIVE_CLOCK_UNKNOWN_OR_LATE")
        if cell["state"] == "VALID":
            return cell["value"]
        if cell["state"] == "SOURCE_MISSING":
            return None
        raise ValueError("REQUIRED_FACT_STATE:" + cell["state"])


def jkp_correction(current, source_id, context, spec, selected, security, target, signal, base):
    modified = deepcopy(spec)
    entry = modified["source_entry"]
    entry["numeric_fields"] = sorted(set(entry["numeric_fields"]) | {"cashneq", "investmentsc"})
    missing = set(entry["numeric_fields"]) - set(context.fields)
    if missing:
        raise ValueError("UNBOUND_CURRENT_CASH_ROLE:" + ",".join(sorted(missing)))
    module, operator = base.components(spec)

    def calculate(_name, child_context, count):
        try:
            result = current.calculate_corrected(source_id, child_context, count=count,
                                                 original_calculate=operator.calculate)
        except Exception as exc:
            # The pinned reader can raise before the broad-cash combiner sees a
            # known source null. The current compound input still requires both.
            code = getattr(exc, "code", str(exc))
            if code == "MISSING_BROAD_CASH_COMPONENT" or code.startswith(
                    ("SOURCE_MISSING_RAW_ROLE:cashneq:", "SOURCE_MISSING_RAW_ROLE:investmentsc:")):
                raise operator.InputIssue("HELD_MISSING_BROAD_CASH_COMPONENT") from exc
            raise
        if result["project_version"] != current.VERSION:
            raise ValueError("wrong revised cash version")
        return result["raw"]

    return context._jkp(modified, module, SimpleNamespace(calculate=calculate), entry, selected,
                        security, target, signal)


def fiscal_correction(current, source_id, request, objects, manifest):
    module = objects["module"]
    base = module.BASE
    signal = base.aware(request["signal_available_at"])
    target = base.target_month(request["score_period"])
    origin = "ARTIFICIAL" if manifest["origin"] == "ARTIFICIAL_SYNTHETIC" else "REAL"
    contracts = objects["meta"]["field_contracts"]
    spec = module.SPECS[source_id]
    for field in ("cashneq", "investmentsc"):
        contract = contracts.get(field, {})
        if (contract.get("normalized_unit"), contract.get("consumer_scale_power10"),
                contract.get("currency_basis")) != ("currency", 0, "NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED"):
            raise ValueError(f"UNBOUND_CURRENT_CASH_FIELD_CONTRACT:{field}")
    for security in request["security_ids"]:
        context = objects["contexts"][security]
        module.preflight(module.request(source_id, security, origin), objects["meta"])
        if context.sid != security or context.origin != origin:
            raise ValueError("correction context does not match requested security and origin")
        selected = context.asof(security, request["signal_available_at"])
        if source_id in current.JKP_CASH_AFFECTED:
            value, state, reason, used, details = jkp_correction(
                current, source_id, context, spec, selected, security, target, signal, base)
            version = current.VERSION
        else:
            supply = AnnualValues(context, base, target, selected, signal)
            version = current.cash_quality.VERSION if source_id in current.cash_quality.SOURCES else current.VERSION
            try:
                result = current.calculate_corrected(source_id, supply)
                value, state, reason = result["raw"], status(result), result.get("reason", "VALUE")
            except ValueError as exc:
                value, reason = None, str(exc)
                state = "SOURCE_NULL" if reason in KNOWN_NULL else "HELD"
            used, details = supply.used, {"carry": spec["model"]}
        clocks = [base.aware(r[k]) for r in used
                  for k in ("native_assumed_available_at", "model_anchor_next_session_close") if r.get(k)]
        if any(at > signal for at in clocks):
            value, state, reason = None, "HELD", "REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL"
        amended = {**spec, "project_version": version}
        yield base.output(amended, security, request["score_period"], value, state, reason, used, details)


def reference_correction(current, source_id, objects, manifest):
    payload = objects["_d46_prepared_payload"]
    return current.calculate_corrected(source_id, {
        "price": payload["price"], "daily_reference": payload["daily"], "monthly_reference": payload["monthly"],
        "sessions": payload["sessions"], "test_only": manifest["origin"] == "ARTIFICIAL_SYNTHETIC",
    })["rows"]


def compute(current, source_id, request, objects, manifest):
    if source_id.startswith(PRICE_PREFIXES):
        return numeric_price_correction(current, source_id, objects, request)
    if source_id == REFERENCE_ID:
        return reference_correction(current, source_id, objects, manifest)
    return fiscal_correction(current, source_id, request, objects, manifest)
