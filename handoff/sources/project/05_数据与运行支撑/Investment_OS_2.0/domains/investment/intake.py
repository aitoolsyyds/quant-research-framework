"""S02-01..04. Caller-owned SQLite, no clock, fetcher or task dispatch.

The host supplies two independent read-only lookups. identify(subject, as_of)
returns a permanent in-scope security ID or None. resolve(receipt_id) checks
current research/retention rights and returns the original, pinned Source or
None. Never construct either lookup from a submission or this database.
"""

from collections import defaultdict
from dataclasses import asdict, dataclass
from difflib import SequenceMatcher
from hashlib import sha256
import json
import re
import sqlite3
from typing import Callable

from domains.data_support.point_in_time import _time


def _stamp(value):
    return _time(value).isoformat(timespec="microseconds")


@dataclass(frozen=True, slots=True)
class Source:
    """Host-verified metadata. All metadata must itself be retainable.

    document_id is the confirmed cross-feed announcement identity, otherwise
    leave it unset. revision_id is scoped to that document. For a correction
    use relation='revision' and the verified predecessor, or 'unknown' when
    unresolved. Offsets are Unicode character offsets into the UTF-8 original.
    processed_at includes the actual checked read and release for intake.
    Excerpt-only rights require a separately pinned digest of the allowed span.
    """
    receipt_id: str
    license_id: str
    source_id: str
    announcement_id: str
    revision_id: str
    security_id: str
    event_type: str
    title: str
    address: str
    published_at: str
    available_at: str
    received_at: str
    processed_at: str
    source_sha256: str
    retention: str
    page: int
    location: str
    start: int
    end: int
    document_id: str | None = None
    relation: str = "initial"
    previous_revision: str | None = None
    changed_fields: tuple[str, ...] = ()
    priority: str = "normal"
    excerpt_sha256: str | None = None


def install(db: sqlite3.Connection) -> None:
    for name in ("tasks", "evidence", "links", "leads"):
        db.execute(f"""CREATE TABLE IF NOT EXISTS inv_intake_{name} (
            id TEXT NOT NULL PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL
        )""")


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False)


def _sha(text):
    return sha256(text.encode("utf-8")).hexdigest()


def _id(*key):
    return _sha(_json(key))


def _text(value):
    if type(value) is not str or not value or value.strip() != value or not value.isprintable():
        raise ValueError("invalid or missing text")
    return value


def _fields(values):
    if type(values) not in (list, tuple):
        raise ValueError("expected a list of field names")
    return sorted({_text(value) for value in values})


def _priority(value):
    if value not in ("low", "normal", "high"):
        raise ValueError("invalid research priority")
    return value


def _unpack(table, row):
    key, body, digest = row
    if _id(table, key, body) != digest:
        raise ValueError("intake integrity failure")
    return json.loads(body)


def _read(db, table, key):
    row = db.execute(f"SELECT id,body,digest FROM inv_intake_{table} WHERE id=?",
                     (_text(key),)).fetchone()
    if row is None:
        raise KeyError(key)
    return _unpack(table, row)


def _append(db, table, key, record):
    body = _json(record)
    result = db.execute(f"""INSERT INTO inv_intake_{table} (id,body,digest)
                            VALUES (?,?,?) ON CONFLICT(id) DO NOTHING""",
                        (key, body, _id(table, key, body)))
    if result.rowcount == 1:
        return True
    if _json(_read(db, table, key)) != body:
        raise ValueError("same ID with different content")
    return False


def _questions(question):
    parts = [p.strip() for p in re.split(r"[；;。？！?!、]|以及|并且|同时", question) if p.strip()]
    if not parts:
        raise ValueError("empty question")
    questions = []
    needed = {"原文", "反证"}
    for part in parts:
        if re.search("利润|盈利|净利|营收|收入|毛利|现金流", part):
            needed.update(("财报", "报告期"))
            questions.extend((f"哪份财报、哪个报告期支持「{part}」？",
                              "同口径对比是否成立，有无一次性损益等反证？"))
        elif re.search("全面|所有|综合|怎么样|怎么看|值得|分析一下|研究一下", part):
            questions.extend((f"「{part}」涉及哪些已披露的经营变化？",
                              "同期有哪些价格或公告事件？", "哪些反证可以推翻假设？"))
            needed.update(("公告", "行情"))
        else:
            questions.extend((f"哪份原文支持「{part}」？", f"有哪些反证可推翻「{part}」？"))
    return list(dict.fromkeys(questions)), sorted(needed)


def _source(grant, receipt_id):
    if type(grant) is not Source or grant.receipt_id != receipt_id:
        raise PermissionError("no matching upstream receipt")
    for value in (grant.license_id, grant.source_id, grant.announcement_id, grant.revision_id,
                  grant.security_id, grant.event_type, grant.title, grant.address, grant.location):
        _text(value)
    if grant.document_id is not None:
        _text(grant.document_id)
    if grant.retention not in ("full", "excerpt", "reference"):
        raise PermissionError("retention not permitted")
    if not re.fullmatch("[0-9a-f]{64}", _text(grant.source_sha256)):
        raise ValueError("missing original digest")
    if grant.retention == "excerpt" or grant.excerpt_sha256 is not None:
        if not re.fullmatch("[0-9a-f]{64}", _text(grant.excerpt_sha256)):
            raise ValueError("invalid excerpt digest")
    if (any(type(v) is not int for v in (grant.page, grant.start, grant.end))
            or grant.page < 1 or not 0 <= grant.start < grant.end):
        raise ValueError("invalid page or span")
    if grant.relation == "revision":
        if _text(grant.previous_revision) == grant.revision_id:
            raise ValueError("self revision")
    elif grant.relation not in ("initial", "unknown") or grant.previous_revision is not None:
        raise ValueError("invalid revision relation")
    _priority(grant.priority)
    data = asdict(grant)
    data["changed_fields"] = _fields(grant.changed_fields)
    clocks = ("published_at", "available_at", "received_at", "processed_at")
    data["source_clocks"] = {name: data[name] for name in clocks}
    for name in clocks:
        data[name] = _stamp(data[name])
    if (not data["published_at"] <= data["available_at"] <= data["processed_at"]
            or data["received_at"] > data["processed_at"]):
        raise ValueError("inconsistent source clocks")
    return data


def _same_source(stored, current):
    # Older receipts only froze UTC. Never infer or backfill their original offsets.
    if "source_clocks" not in stored:
        current = {key: value for key, value in current.items() if key != "source_clocks"}
    return stored == current


def _family(data):
    identity = (["confirmed", data["document_id"]] if data["document_id"] is not None
                else ["local", data["source_id"], data["announcement_id"]])
    return _id(data["security_id"], data["event_type"], identity)


def _event_id(data):
    return _id(_family(data), data["revision_id"])


def _retain(data, original):
    if original is None:
        return {"status": "missing_original", "content": None, "quote": None}
    if type(original) is not str or _sha(original) != data["source_sha256"]:
        raise ValueError("original digest mismatch")
    quote = original[data["start"]:data["end"]]
    if data["end"] > len(original) or not quote.strip():
        raise ValueError("original location not found")
    if data["excerpt_sha256"] is not None and data["excerpt_sha256"] != _sha(quote):
        raise ValueError("original location mismatch")
    return {"status": "verified",
            "content": original if data["retention"] == "full" else None,
            "quote": quote if data["retention"] != "reference" else None,
            "quote_sha256": _sha(quote)}


class Intake:
    def __init__(self, db: sqlite3.Connection, *, resolve: Callable[[str], Source | None],
                 identify: Callable[[str, str], str | None]):
        self.db = db
        self.resolve = resolve
        self.identify = identify

    def submit(self, request_id, question, *, subject=None, path, as_of,
               origin="manual", priority="normal", missing=()):
        """Register the initial needs. A clue without identity cannot bind evidence."""
        if origin not in ("manual", "system") or path not in ("value", "short_term"):
            raise ValueError("invalid origin or research path")
        cutoff = _stamp(as_of)
        questions, types = _questions(_text(question))
        if type(subject) is str and not subject.strip():
            subject = None
        research_id = _id("research", _text(request_id))
        try:
            stored = self.task(research_id)
        except KeyError:
            security = None if subject is None else self.identify(_text(subject), cutoff)
        else:
            security = stored["scope"]["security_id"]
        gaps = set(types).union(_fields(missing))
        if security is None:
            gaps.add("证券身份")
        else:
            _text(security)
        task = {"request_id": request_id, "research_id": research_id, "origin": origin,
                "question": question, "questions": questions, "evidence_types": types,
                "scope": {"subject": subject, "security_id": security, "path": path,
                          "as_of": cutoff}, "priority": _priority(priority),
                "gaps": sorted(gaps), "status": "pending_identity" if security is None else "research"}
        _append(self.db, "tasks", research_id, task)
        return task

    def task(self, research_id):
        return _read(self.db, "tasks", research_id)

    def _lookup(self, receipt_id):
        return _source(self.resolve(_text(receipt_id)), receipt_id)

    def evidence(self, evidence_id):
        """Read the exact cited version, including superseded versions."""
        record = _read(self.db, "evidence", evidence_id)
        self._verify(record)
        return record

    def _verify(self, record):
        data = record["source"]
        if not _same_source(data, self._lookup(data["receipt_id"])):
            raise PermissionError("source or license binding changed")
        if record["status"] == "missing_original":
            expected = _retain(data, None)
        elif data["retention"] == "full":
            expected = _retain(data, record["content"])
        else:
            if record["content"] is not None or record["status"] != "verified":
                raise ValueError("invalid retained copy")
            if data["retention"] == "reference":
                if record["quote"] is not None:
                    raise ValueError("reference contains text")
            elif not _sha(record["quote"]) == record["quote_sha256"] == data["excerpt_sha256"]:
                raise ValueError("excerpt digest mismatch")
            return
        if any(record.get(k) != v for k, v in expected.items()):
            raise ValueError("retained copy mismatch")

    def freeze(self, receipt_id, original):
        """Append one observation. trigger_ids lists newly resolved leads, once each.

        A late predecessor can resolve a different, already received revision.
        No notification or scheduling is performed here.
        """
        data = self._lookup(receipt_id)
        retained = _retain(data, original)
        evidence_id = _id(receipt_id, retained["status"])
        event_id = _event_id(data)
        record = {"source": data, "event_id": event_id, "evidence_id": evidence_id, **retained}
        # Preserve implicit transaction semantics even on the first write.
        if not self.db.in_transaction and self.db.autocommit == sqlite3.LEGACY_TRANSACTION_CONTROL:
            if self.db.isolation_level is not None:
                self.db.execute("BEGIN")
        self.db.execute("SAVEPOINT inv_intake_freeze")
        try:
            result = self._register(record)
        except BaseException:
            self.db.execute("ROLLBACK TO inv_intake_freeze")
            raise
        finally:
            self.db.execute("RELEASE inv_intake_freeze")
        return result

    def _register(self, record):
        data = record["source"]
        evidence_id, event_id = record["evidence_id"], record["event_id"]
        # Both retention states belong to one immutable upstream receipt.
        keys = tuple(_id(data["receipt_id"], state) for state in ("missing_original", "verified"))
        for row in self.db.execute("SELECT id,body,digest FROM inv_intake_evidence WHERE id IN (?,?)", keys):
            prior = _unpack("evidence", row)
            if not _same_source(prior["source"], data):
                raise ValueError("same receipt with different source")
            if prior["evidence_id"] == evidence_id:
                record["source"] = prior["source"]
        inserted = _append(self.db, "evidence", evidence_id, record)
        result = {"evidence_id": evidence_id, "event_id": event_id, "inserted": inserted,
                  "status": record["status"], "triggered": False, "trigger_ids": []}
        if record["status"] == "missing_original":
            return result
        cutoff = data["processed_at"]
        rows = self._announcement_history(data, cutoff, cutoff)
        event = next(item for item in rows if item["event_id"] == event_id)
        family = event["family_id"]
        # A backfill can resolve multiple revisions with different affected fields.
        # Never promote an intermediate branch if the latest chain is disputed.
        later = set()
        for row in self.db.execute("SELECT id,body,digest FROM inv_intake_evidence"):
            source = _unpack("evidence", row)["source"]
            if source["processed_at"] > cutoff and _family(source) == family:
                later.add(source["processed_at"])
        if later:
            latest = max(later)
            current = self.verified_events_by_announcement(latest, security_id=data["security_id"])
            if any(item["family_id"] == family for item in current["events"]):
                for at in sorted(later - {latest}):
                    rows.extend(self._announcement_history(data, at, at))
                rows.extend(current["events"])
        for item in rows:
            if (item["family_id"] == family and item["current"] and item["status"] == "verified"):
                lead_id = item["event_id"]
                if _append(self.db, "leads", lead_id, {"event_id": lead_id}):
                    result["trigger_ids"].append(lead_id)
        result["triggered"] = event_id in result["trigger_ids"]
        return {**event, **result, "status": event["status"]}

    def cite(self, research_id, evidence_id, *, linked_at, fields=(), card_id=None):
        """Bind a task or immutable card version. Empty fields mean the whole item."""
        task = self.task(research_id)
        scope = task["scope"]
        record = self.evidence(evidence_id)
        data = record["source"]
        at = _stamp(linked_at)
        if (scope["security_id"] != data["security_id"] or record["status"] != "verified"
                or data["processed_at"] > min(at, scope["as_of"])):
            raise ValueError("evidence unavailable for research scope")
        visible = self._announcement_history(data, scope["as_of"], at)
        if not any(event["current"] and event["status"] == "verified"
                   and evidence_id in event["evidence_ids"] for event in visible):
            raise ValueError("superseded or disputed evidence")
        if card_id is not None:
            _text(card_id)
        link = {"research_id": research_id, "card_id": card_id, "evidence_id": evidence_id,
                "event_id": record["event_id"], "linked_at": at, "fields": _fields(fields)}
        _append(self.db, "links", _id(research_id, card_id, evidence_id), link)
        return link

    def _announcement_history(self, data, as_of, known_as_of):
        events, blocked = self._history(as_of, known_as_of, data["security_id"],
                                        isolate_permissions=True)
        if _family(data) in blocked:
            raise PermissionError("source or license binding changed")
        return events

    def history(self, as_of, *, known_as_of=None, security_id=None):
        """Historical visibility by availability, optionally limited by real reads.

        Retain parallel branches and all earlier versions for audit. No read
        cutoff means a retrospective reconstruction only. A replay never
        includes a read later than the decision, even on a later audit.
        """
        events, _ = self._history(as_of, known_as_of, security_id, isolate_permissions=False)
        return events

    def _history(self, as_of, known_as_of, security_id, *, isolate_permissions, research_read_at=None):
        cutoff = _stamp(as_of)
        known = None if known_as_of is None else min(cutoff, _stamp(known_as_of))
        if research_read_at is not None:
            if known is not None or _stamp(research_read_at) < cutoff:
                raise ValueError("invalid reconstruction clock")
            known = _stamp(research_read_at)
        if security_id is not None:
            _text(security_id)
        families = defaultdict(lambda: defaultdict(list))
        bindings = defaultdict(set)
        blocked = set()
        for row in self.db.execute("SELECT id,body,digest FROM inv_intake_evidence ORDER BY rowid"):
            record = _unpack("evidence", row)
            data = record["source"]
            if (security_id is not None and data["security_id"] != security_id
                    or data["available_at"] > cutoff
                    or known is not None and data["processed_at"] > known):
                continue
            family = _family(data)
            # Revisions distinguish events, but cannot change the announcement's identity.
            local = (data["security_id"], data["event_type"], data["source_id"],
                     data["announcement_id"])
            bindings[local].add(family)
            try:
                self._verify(record)
            except PermissionError:
                if not isolate_permissions:
                    raise
                blocked.add(family)
                continue
            families[family][data["revision_id"]].append(record)
        links = defaultdict(list)
        for row in self.db.execute("SELECT id,body,digest FROM inv_intake_links ORDER BY id"):
            link = _unpack("links", row)
            if link["linked_at"] <= cutoff and (known is None or link["linked_at"] <= known):
                links[link["event_id"]].append(link)
        events = []
        disputed = {family for ids in bindings.values() if len(ids) > 1 for family in ids}
        for family, versions in families.items():
            if family in blocked:
                continue
            timeline = _timeline(versions, links)
            if family in disputed:
                for item in timeline:
                    item.update(status="conflict", current=False, reason="ambiguous_announcement")
            events.extend(timeline)
        events.sort(key=lambda e: (e["available_at"], e["event_id"]))
        by_security = defaultdict(list)
        for event in events:
            event["mode"] = "research" if known_as_of is None else "replay"
            event["related"] = []
            previous = by_security[event["security_id"]]
            for other in previous:
                if _similar(event, other):
                    event["related"].append(other["event_id"])
                    other["related"].append(event["event_id"])
            previous.append(event)
        return events, blocked

    def revision_chains(self, security_id, *, as_of, read_at, mode):
        """Authorized chains, including originals, for located research only.

        A missing or disputed correction invalidates that family. In reconstruction
        only, a document public by as_of may have been processed by a later read_at.
        """
        _text(security_id)
        if mode not in ("research", "replay") or _stamp(read_at) < _stamp(as_of):
            raise ValueError("invalid research cutoff")
        events, blocked = self._history(
            as_of, read_at if mode == "replay" else None, security_id, isolate_permissions=True,
            research_read_at=read_at if mode == "research" else None)
        families = defaultdict(list)
        for event in events:
            families[event["family_id"]].append(event)
        # Missing key means unknown at cutoff. None denotes a known gap.
        result = dict.fromkeys(blocked)
        for key, rows in families.items():
            usable = all(row["status"] == "verified" for row in rows) and any(row["current"] for row in rows)
            result[key] = rows if usable else None
        return result

    def verified_events(self, as_of, *, known_as_of=None, security_id=None):
        """Latest unambiguous events actually read by the decision cutoff."""
        known = as_of if known_as_of is None else known_as_of
        return [e for e in self.history(as_of, known_as_of=known, security_id=security_id)
                if e["current"] and e["status"] == "verified"]

    def verified_events_by_announcement(self, as_of, *, known_as_of=None, security_id=None):
        """Return verified events and permission gaps for the visible announcements.

        A denied receipt blocks its whole announcement family. Gaps expose
        only the opaque family ID and a reason. Integrity errors still raise.
        """
        known = as_of if known_as_of is None else known_as_of
        events, blocked = self._history(as_of, known, security_id, isolate_permissions=True)
        return {"events": [e for e in events if e["current"] and e["status"] == "verified"],
                "gaps": [{"family_id": family, "reason": "permission_denied"}
                         for family in sorted(blocked)]}


def _similar(left, right):
    if left["family_id"] == right["family_id"] or left["security_id"] != right["security_id"]:
        return False
    a, b = (re.sub(r"[\W_]+", "", e["title"].casefold()) for e in (left, right))
    # Only a navigation hint. Neither merge nor revision selection uses similarity.
    return bool(a and b and (a in b or b in a or SequenceMatcher(None, a, b).ratio() >= 0.8))


def _version(records):
    copies = [r for r in records if r["status"] == "verified"]
    first = min(copies or records, key=lambda r: (r["source"]["available_at"],
                                                 r["source"]["processed_at"], r["evidence_id"]))
    data = first["source"]
    status = first["status"]
    for item in records:
        other = item["source"]
        if any(data[k] != other[k] for k in ("source_sha256", "relation", "previous_revision",
                                             "changed_fields")):
            status = "conflict"
    return {"event_id": first["event_id"], "family_id": _family(data),
            "security_id": data["security_id"], "event_type": data["event_type"],
            "revision_id": data["revision_id"], "document_id": data["document_id"],
            "source_id": data["source_id"], "announcement_id": data["announcement_id"],
            "title": data["title"], "priority": data["priority"],
            "available_at": data["available_at"], "published_at": data["published_at"],
            "received_at": data["received_at"], "processed_at": data["processed_at"],
            "evidence_id": first["evidence_id"], "evidence_ids": [r["evidence_id"] for r in copies],
            "missing_ids": [r["evidence_id"] for r in records if r["status"] == "missing_original"],
            "sources": [{"source_id": r["source"]["source_id"],
                         "announcement_id": r["source"]["announcement_id"],
                         "evidence_id": r["evidence_id"]} for r in copies],
            "previous_revision": data["previous_revision"], "relation": data["relation"],
            "changed_fields": data["changed_fields"], "status": status, "current": False,
            "reason": "new_event" if data["relation"] == "initial" else "revision",
            "affected_research": [], "affected_cards": []}


def _timeline(versions, links):
    """A linear predecessor chain is required. Arrival order never breaks ties."""
    events = {key: _version(records) for key, records in versions.items()}
    children = defaultdict(list)
    conflict = False
    for key, event in events.items():
        parent = event["previous_revision"]
        children[parent].append(key)
        if (event["relation"] == "unknown" or event["status"] == "conflict"
                or parent is not None and (parent not in events
                    or events[parent]["available_at"] > event["available_at"])):
            conflict = True

    chain = []
    key = None
    while len(children[key]) == 1:
        key = children[key][0]
        chain.append(events[key])
    if conflict or len(chain) != len(events):
        for event in events.values():
            event.update(status="conflict", reason="unresolved_revision")
        return events.values()

    chain[-1]["current"] = True
    dependencies = []
    for event in chain:
        changed = set(event["changed_fields"])
        affected = [link for link in dependencies
                    if not changed or not link["fields"] or changed.intersection(link["fields"])]
        event["affected_research"] = sorted({link["research_id"] for link in affected})
        event["affected_cards"] = sorted({link["card_id"] for link in affected if link["card_id"]})
        dependencies.extend(links[event["event_id"]])
    return chain
