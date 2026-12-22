"""Read-only S02-05/06 background attached to a specific reviewed research card.

The host supplies independent attachment pins and authorized source histories.
Only the offline reviewer replays them. A background attachment does not turn
a hypothesis into a decision input or grant permission to calculate anything.
"""
from copy import deepcopy

from domains.control.contracts import _fields, _require, _text, _time, digest
from domains.investment.context import industry_context, macro_context


_KINDS = {"macro": ("宏观", macro_context), "industry": ("行业", industry_context)}
_SCOPE = ("run_id", "account_id", "config_id")
_CARD = ("instrument_id", "origin_strategy_id", "card_id", "version")
_FIELDS = (*_SCOPE, *_CARD, "context_id", "kind", "card_sha256", "as_of", "published_at",
           "received_at", "spec", "result_sha256")


def _replay(packet, key, pin, binding, cards, resolve):
    _require(type(packet) is dict and digest(packet) == pin, "CONTEXT_PIN")
    _fields(packet, _FIELDS)
    kind = packet["kind"]
    _require(packet["context_id"] == _text(key) and kind in _KINDS
             and all(packet[k] == binding[k] for k in _SCOPE), "CONTEXT_SCOPE")
    card = cards.get(digest([packet[k] for k in _CARD]))
    _require(card and card["source_sha256"] == packet["card_sha256"], "CONTEXT_CARD")
    _require(_time(packet["as_of"]) <= _time(packet["published_at"]) <= _time(packet["received_at"])
             <= _time(card["decision_at"]) <= _time(binding["started_at"]), "CONTEXT_TIME")
    spec = packet["spec"]
    allowed = {"pins", "paths"} | ({"question", "impact_scope", "unknowns"} if kind == "macro"
                                   else {"industry", "valid_until"})
    _require(type(spec) is dict and spec.keys() <= allowed and type(spec.get("pins")) is list
             and ("question" if kind == "macro" else "industry") in spec, "CONTEXT_SPEC")
    pins = spec["pins"]
    _require(all(type(p) in (list, tuple) and len(p) == 2 and _text(p[0]) and _text(p[1]) for p in pins)
             and len(set(p[0] for p in pins)) == len(pins), "CONTEXT_DUPLICATE")
    if kind == "industry":
        _require("valid_until" in spec and _time(card["decision_at"]) < _time(spec["valid_until"]),
                 "CONTEXT_EXPIRED")
    result = _KINDS[kind][1](**spec, resolve=resolve, as_of=packet["as_of"], mode="replay")
    _require(digest(result) == packet["result_sha256"], "CONTEXT_REPLAY")
    return card, result


def _project(packet, pin, card, result):
    key, kind = packet["context_id"], packet["kind"]
    name = _KINDS[kind][0]
    base = {k: card[k] for k in _CARD}
    base.update(context_id=key, context_kind=name, context_sha256=pin, as_of=result["as_of"],
                card_sha256=card["source_sha256"], decision_at=card["decision_at"],
                result_sha256=packet["result_sha256"], available_at=packet["received_at"],
                valid_until=min(card["valid_until"], result.get("valid_until", card["valid_until"]), key=_time))
    if kind == "macro":
        base["question"] = result["question"]
        if result["impact_scope"]:
            base["scope_detail"] = "、".join(result["impact_scope"])
        if result["unknowns"]:
            base["unknowns"] = "、".join(result["unknowns"])
        slices = [{"facts": result["facts"]}]
    else:
        base["industry"] = result["industry"]
        slices = result["slices"]

    usable = set()
    for part in slices:
        for fact in part["facts"]:
            ev = fact["evidence"]
            if ev["excerpt"] is None or ev["published_at"] is None:
                continue
            usable.add(ev["id"])
            metric = fact.get("topic") or fact.get("metric")
            row = dict(base, record_id=digest([key, "fact", ev["id"]]), item_type="资料",
                       label=f"{name}资料 · {metric} · {card['instrument_id']}", metric=metric,
                       source_ref=ev["document_id"], source_sha256=ev["sha256"], evidence_ref=ev["id"],
                       revision_id=ev["revision_id"], locator=ev["locator"], document_id=ev["document_id"],
                       received_at=ev["received_at"], read_at=ev["read_at"], published_at_source=ev["published_at"])
            row.update({k: fact[k] for k in ("value", "unit", "finding") if k in fact})
            if fact.get("currency"):
                row["source_currency"] = fact["currency"]
            if "period" in fact:
                row["period"] = " 至 ".join(fact["period"])
            if "slice" in part:
                row["scope_detail"] = " · ".join(part["slice"])
                if part["missing_metrics"]:
                    row["unknowns"] = "缺少指标 " + "、".join(part["missing_metrics"])
            yield row

    for i, path in enumerate(result.get("transmission", result.get("exposures", []))):
        support, against = ([x["id"] for x in path[k]] for k in ("support", "against"))
        if path["status"] != "hypothesis" or not set(support + against) <= usable:
            continue
        row = dict(base, record_id=digest([key, "hypothesis", i]), item_type="研究假设",
                   label=f"{name}假设 · {path['target']}（因果未证实）", source_ref=key, source_sha256=pin,
                   mechanism=" → ".join(path["mechanism"]), impact=path["effect"], evidence_ids=support,
                   counter_evidence=against, invalidation_rule=path["falsifier"])
        if path["confounders"]:
            row["confounders"] = "、".join(path["confounders"])
        if "role" in path:
            row.update(role=path["role"], scope_detail=" · ".join(path["slice"]))
        yield row


def context_page(binding, pins, host):
    _require(type(pins) is dict, "CONTEXT_INDEX")
    if pins:
        _require(host and callable(host.get("read_context")) and callable(host.get("resolve_context_evidence")),
                 "CONTEXT_READER")
    cards = {digest([c[k] for k in _CARD]): c for c in binding["pages"].get("research", [])}
    rows, gaps, present, seen = [], set(), set(), set()
    for key, pin in sorted(pins.items()):
        packet = deepcopy(host["read_context"](_text(key)))
        card, result = _replay(packet, key, pin, binding, cards, host["resolve_context_evidence"])
        kind = packet["kind"]
        identity = (card["record_id"], kind, packet["result_sha256"])
        _require(identity not in seen, "CONTEXT_DUPLICATE")
        seen.add(identity)
        records = list(_project(packet, pin, card, result))
        if records:
            present.add(kind)
            rows.extend(records)
        if not records or result["status"] != "descriptive" or result["gaps"]:
            gaps.add(kind.upper() + "_LIMITED")
    gaps.update(k.upper() + "_MISSING" for k in _KINDS.keys() - present)
    return rows, sorted(gaps)
