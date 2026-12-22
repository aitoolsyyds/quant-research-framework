"""C36 MomRev/MomVol fixed mathematics on an explicitly scoped own-month packet."""
from common import HERE, MIB, SOURCES, VERSION, doc, publish, require
from supply import PreparedMonth, clock, frozen_operators, KNOWN
from argparse import ArgumentParser
from fractions import Fraction
import os


def calculate(packet):
    ctx = PreparedMonth(packet)
    core, trace, _ = frozen_operators()
    t = len(ctx.cal) - 1
    counts = {}
    nodes = {}

    def advance(at):
        ctx.max_clock = at if ctx.max_clock is None else max(ctx.max_clock, at)

    def leaf(native, index, field):
        if index < 0:
            ctx.nulls.add("STRUCTURAL_PREHISTORY")
            return None
        month = ctx.cal[index]["month"]
        row = ctx.cells.get((native, month, field))
        ctx.refs["LEAF", native, index, field] = row["source_locator"] if row else None
        if row is None:
            ctx.held.add("UNSUPPLIED_REQUIRED_CELL:" + field)
            return None
        if row["state"] not in KNOWN or row["model_at"] is None:
            ctx.held.add(row["reason"] if row["state"] == "HELD" else "UNKNOWN_INPUT_CLOCK:" + field)
            return None
        at = clock(row["model_at"])
        if not clock(ctx.cal[index]["input_ready_at"]) <= at <= ctx.signal:
            ctx.held.add("INPUT_OUTSIDE_OWN_NODE_MODEL_CLOCK:" + field)
            return None
        advance(at)
        if row["state"] != "VALID":
            ctx.nulls.add(row["reason"])
            return None
        return Fraction.from_float(float(row["value"]))

    def count_gate(native, index):
        fact = ctx.counts.get(native)
        ctx.refs["COUNT", native, index] = fact["locator"] if fact else None
        if fact is None or fact["model_at"] is None:
            ctx.held.add("OBSERVED_MONTH_COUNT_CLOCK_OR_PROOF_UNKNOWN")
            return None
        at = clock(fact["model_at"])
        # An independently proved previous lower bound already above 24 stays usable.
        # A supplied upper bound is explicitly for the output month.
        if at > ctx.signal:
            ctx.held.add("OBSERVED_MONTH_COUNT_OUTSIDE_OWN_NODE_CLOCK")
            return None
        advance(at)
        if fact["lower"] is not None and fact["lower"] >= 24:
            return True
        if fact["upper"] is not None and fact["upper"] < 24:
            ctx.nulls.add("OBSERVED_MONTH_COUNT_UPPER_BELOW24")
            return False
        ctx.held.add("OBSERVED_MONTH_COUNT24_UNRESOLVED")
        return None

    ctx.leaf = leaf
    ctx.count_gate = count_gate

    class Monthly(core.Monthly):
        def ranked(self, label, index, fn, ranker=None):
            require(index == t and ranker is not None, "ONLY_CURRENT_MONTH_QUANTILE")
            if label not in self.ranks:
                previous = ctx.held, ctx.nulls, ctx.refs, ctx.max_clock
                ctx.held, ctx.nulls, ctx.refs, ctx.max_clock = set(), set(), {}, None
                try:
                    if not ctx.complete_reference:
                        ctx.held.add("INCOMPLETE_OR_UNRESOLVED_MONTHLY_REFERENCE")
                    if ctx.reference_clock is None or ctx.reference_clock > ctx.signal:
                        ctx.held.add("REFERENCE_NOT_KNOWN_AT_OWN_RANK_CLOCK")
                    values = {}
                    if not ctx.held:
                        advance(ctx.reference_clock)
                        values = {native: fn(native) for native in ctx.roster}
                    result = {} if ctx.held else ranker(values)
                    self.ranks[label] = result
                    self.traces[label] = ctx.held, ctx.nulls, ctx.max_clock
                    nodes[label] = {
                        "index": index, "reference_locator": ctx.reference["locator"],
                        "declared_reference_clock": ctx.reference["known_at"],
                        "used_clock": ctx.max_clock.isoformat() if ctx.max_clock else None,
                        "expected": len(ctx.reference["expected_members"]), "supplied": len(ctx.roster),
                        "ranked": 0 if ctx.held else sum(v is not None for v in values.values()),
                        "held_reasons": sorted(ctx.held), "dependency_trace": trace.trace_root(ctx.refs),
                    }
                finally:
                    ctx.held, ctx.nulls, ctx.refs, ctx.max_clock = previous
            held, nulls, max_clock = self.traces[label]
            ctx.held.update(held)
            ctx.nulls.update(nulls)
            if max_clock is not None:
                advance(max_clock)
            ctx.refs["NODE", label, index] = label
            return self.ranks[label]

    op = Monthly(ctx)
    rows = []
    for source in SOURCES:
        request = core.request(source)
        for native in ctx.output_ids:
            ctx.held, ctx.nulls, ctx.refs = set(), set(), {}
            ctx.max_clock = ctx.output_clock
            raw = op.value(source, native, t)
            if ctx.held:
                status, raw, reasons = "HELD", None, sorted(ctx.held)
            elif raw is None:
                ctx.nulls.add("UNDEFINED_OR_NOT_IN_REQUIRED_GROUP")
                status, reasons = "SOURCE_NULL", sorted(ctx.nulls)
            else:
                status, raw, reasons = "FINITE", float(raw), []
            counts[status] = counts.get(status, 0) + 1
            rows.append({
                "source_id": source, "source_version": request["source_version"],
                "fixed_case_math_project_version": request["project_version"],
                "execution_version": VERSION, "input_basis": request["input_basis"],
                "parameters": request["parameters"], "raw": raw, "status": status, "reasons": reasons,
                "raw_kind": "float64", "unit": ("BINARY_INDICATOR" if source.endswith("MomRev") else "ORDINAL_DECILE"),
                "security_id": native, "period_id": ctx.target, "signal_model_at": ctx.schedule["signal_model_at"],
                "latest_input_available_at": ctx.max_clock.isoformat(), "actual_available_at": None,
                "actual_published_at": None, "dependency_trace": trace.trace_root(ctx.refs),
            })
    return {
        "origin": ctx.origin, "version": VERSION, "period_id": ctx.target,
        "snapshot_id": packet["snapshot_id"], "calendar_id": packet["calendar_id"],
        "output_pool_locator": ctx.schedule["output_pool_locator"], "rows": rows,
        "nodes": nodes, "state_counts": counts, "strict_historical_known_at_proven": False,
    }


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--synthetic", action="store_true", required=True)
    parser.add_argument("packet")
    parser.add_argument("output")
    args = parser.parse_args()
    from pathlib import Path
    output = Path(args.output)
    require(output.parent == HERE / "synthetic_outputs" and output.resolve() == output,
            "SYNTHETIC_OUTPUT_BOUNDARY")
    input_pin, packet = doc(args.packet, 8 * MIB)
    require(packet.get("origin") == "ARTIFICIAL", "REAL_CLI_NOT_REGISTERED")
    result = calculate(packet)
    result["invocation"] = {
        "pid": os.getpid(), "input": input_pin, "task_id": os.environ.get("PIPELINE_TASK_ID"),
        "task_identity": os.environ.get("PIPELINE_TASK_IDENTITY"),
    }
    print(publish(output, result))


if __name__ == "__main__":
    main()
