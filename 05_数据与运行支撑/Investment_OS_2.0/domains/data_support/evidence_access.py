"""Read-only access to reviewed evidence in the QuantMind index format.

The host installs the verifier and index reader, authenticates the context,
and supplies the clock. The verifier checks current authority and obtains the
grant and digests independently of request fields and the stored index. A grant
also carries the approved preview ranges for that exact source and index.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum
from hashlib import sha256
import json
import re
from typing import Callable


_DEFAULT_PAPER = "arXiv:1601.00991v3"
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,95}")
_PAPER = re.compile(r"arXiv:([0-9]{4}\.[0-9]{4,5}v[1-9][0-9]*)")
_DIGEST = re.compile(r"[a-f0-9]{64}")
_SECRET_REF = re.compile(r"secret:[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_TOKEN = re.compile(r"[+-]?\d+(?:[.,]\d+)*(?!\w)|\w+|%")
_SENSITIVE = re.compile(
    r"(?im)\b(?:authorization|proxy-authorization|set-cookie|cookie)\s*:[^\r\n]*"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*"
    r"|\b(?:api[ _-]?key|access[ _-]?token|refresh[ _-]?token|token|session(?:[ _-]?(?:id|cookie))?"
    r"|password|client[ _-]?secret|secret)[\"']?[ \t]*[:=][ \t]*(?:\"[^\"\r\n]*\"|'[^'\r\n]*'|[^\s,;]+)"
    r"|\bbearer[ \t]+[^\s,;]+"
    r"|\b(?:sk-(?:proj-)?[\w-]{12,}|AKIA[A-Z0-9]{16}|gh[pousr]_[A-Za-z0-9_]{16,})\b"
)
_SEARCH_FIELDS = {"query", "paper_id", "revision_id", "as_of", "decision_at", "page", "table", "top_k"}
_ACCESS_FIELDS = {"paper_id", "revision_id", "as_of", "decision_at", "secret_ref"}
_EXPORTS = {"report", "log", "run_manifest"}
_EXPORT_FIELDS = ("status", "reason", "missing", "receipt", "source_id", "revision_id",
                  "source_sha256", "index_sha256", "available_at", "decision_at", "consumer")
_EXPORT_HIT_FIELDS = ("chunk_id", "page", "table", "locator", "exact_text_offset")


class AccessDenial(str, Enum):
    """Specific safe reasons that a verifier can report without raw exceptions."""

    UNAUTHENTICATED = "UNAUTHENTICATED"
    ACCOUNT_MISMATCH = "ACCOUNT_MISMATCH"
    SCOPE_DENIED = "SCOPE_DENIED"
    LICENSE_DENIED = "LICENSE_DENIED"
    REVOKED = "AUTHORIZATION_REVOKED"
    SECRET_REF_DENIED = "SECRET_REF_DENIED"
    UPSTREAM_DENIED = "UPSTREAM_PERMISSION_DENIED"


@dataclass(frozen=True, slots=True)
class AccessRequest:
    operation: str
    source_id: str
    revision_id: str | None
    decision_at: str
    checked_at: str
    secret_ref: str | None


@dataclass(frozen=True, slots=True)
class ReviewedExcerpt:
    """Approved offsets on one physical page, with absolute redaction offsets.

    The preview may contain up to 140 source characters. Table identifiers come
    from this review, and the body must be corroborated by a verified chunk.
    """

    page: int
    start: int
    end: int
    table: str | None = None
    redact: tuple[tuple[int, int], ...] = ()


@dataclass(frozen=True, slots=True)
class EvidenceGrant:
    """Verified scope with the effective available time, including receipt."""

    source_id: str
    revision_id: str
    source_sha256: str
    index_sha256: str
    available_at: str
    operations: frozenset[str]
    excerpts: tuple[ReviewedExcerpt, ...] = ()
    secret_ref: str | None = None


class _Rejected(ValueError):
    """Internal error whose reason is always a module-owned code."""


def _identifier(value):
    return (type(value) is str and _ID.fullmatch(value) is not None
            and ".." not in value and value[1:2] != ":")


def _instant(value):
    if type(value) is not str or not 1 <= len(value) <= 50:
        raise ValueError
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError
    return result.astimezone(UTC)


def _receipt(operation, status, reason, **verified):
    return {"operation": operation, "status": status, "reason": reason, **verified}


def _denied(request, reason):
    return _receipt(request.operation, "denied", reason, checked_at=request.checked_at)


def _result(receipt, status, reason, **verified):
    return {
        "status": status, "reason": reason, "receipt": receipt,
        "hits": [], "missing": [reason] if reason else [], "consumer": "01", **verified,
    }


def _request(params, operation, now, *, search):
    if type(params) is not dict or params.keys() - (_SEARCH_FIELDS if search else _ACCESS_FIELDS):
        raise _Rejected("UNKNOWN_ACCESS_INPUT")
    source_id = params.get("paper_id", _DEFAULT_PAPER)
    revision_id = params.get("revision_id")
    secret_ref = params.get("secret_ref")
    if not _identifier(source_id) or ("revision_id" in params and not _identifier(revision_id)):
        raise _Rejected("INVALID_EVIDENCE_IDENTIFIER")
    if "secret_ref" in params and (type(secret_ref) is not str or not _SECRET_REF.fullmatch(secret_ref)):
        raise _Rejected("INVALID_SECRET_REFERENCE")
    try:
        checked_at = _instant(now)
        decision_at = _instant(params.get("as_of", params.get("decision_at", now)))
        if "decision_at" in params and _instant(params["decision_at"]) != decision_at:
            raise ValueError
    except (ValueError, OverflowError):
        raise _Rejected("KNOWLEDGE_DECISION_AT_INVALID") from None
    if decision_at > checked_at:
        raise _Rejected("KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION")
    return AccessRequest(operation, source_id, revision_id, decision_at.isoformat(),
                         checked_at.isoformat(), secret_ref)


def _search_options(params):
    query = params.get("query", "Alpha 1")
    if type(query) is not str or not 1 <= len(query) <= 300 or not query.isprintable():
        raise _Rejected("KNOWLEDGE_QUERY_INVALID")
    tokens = [match.group().casefold() for match in _TOKEN.finditer(query)]
    if not tokens:
        raise _Rejected("KNOWLEDGE_QUERY_INVALID")
    page, table = params.get("page"), params.get("table")
    top_k = params.get("top_k", 3)
    if ("page" in params and (type(page) is not int or page < 1)
            or "table" in params and not _identifier(table)
            or type(top_k) is not int or not 1 <= top_k <= 3):
        raise _Rejected("KNOWLEDGE_SEARCH_FILTER_INVALID")
    return tokens, page, table, top_k


def _index_parts(body, grant):
    # Hash the same UTF-8 JSON text stored in paper_revision.body.
    try:
        if type(body) is not str or sha256(body.encode("utf-8")).hexdigest() != grant.index_sha256:
            raise _Rejected("KNOWLEDGE_INDEX_HASH_CHANGED")
        indexed = json.loads(body)
        manifest, pages, chunks = indexed["manifest"], indexed["pages"], indexed["chunks"]
        if type(pages) is not dict or type(chunks) is not list:
            raise ValueError
        if manifest["source_id"] != grant.source_id:
            raise _Rejected("KNOWLEDGE_INDEX_WRONG_SOURCE")
        available_at = _instant(manifest["available_at"])
        received_at = _instant(manifest.get("received_at", manifest["available_at"]))
        if (manifest["source_sha256"] != grant.source_sha256
                or manifest["revision_id"] != grant.revision_id
                or max(available_at, received_at) != _instant(grant.available_at)):
            raise _Rejected("KNOWLEDGE_INDEX_STALE")
        return pages, chunks
    except _Rejected:
        raise
    except (ValueError, TypeError, KeyError, RecursionError, OverflowError):
        raise _Rejected("KNOWLEDGE_INDEX_INVALID") from None


def _reviewed_text(excerpt, page_text):
    if (type(page_text) is not str or type(excerpt.start) is not int or type(excerpt.end) is not int
            or not 0 <= excerpt.start < excerpt.end <= len(page_text)
            or excerpt.end - excerpt.start > 140
            or excerpt.table is not None and not _identifier(excerpt.table)
            or type(excerpt.redact) is not tuple):
        raise _Rejected("KNOWLEDGE_REVIEW_RANGE_INVALID")
    ranges = []
    previous_end = excerpt.start
    for span in excerpt.redact:
        if (type(span) is not tuple or len(span) != 2 or any(type(offset) is not int for offset in span)
                or not previous_end <= span[0] < span[1] <= excerpt.end):
            raise _Rejected("KNOWLEDGE_REDACTION_INVALID")
        ranges.append(span)
        previous_end = span[1]
    # Detect on the full page so excerpt boundaries cannot hide a credential label.
    ranges.extend((max(match.start(), excerpt.start), min(match.end(), excerpt.end))
                  for match in _SENSITIVE.finditer(page_text)
                  if match.start() < excerpt.end and match.end() > excerpt.start)
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    safe = []
    cursor = excerpt.start
    for start, end in merged:
        safe.extend((page_text[cursor:start], "[REDACTED]"))
        cursor = end
    safe.append(page_text[cursor:excerpt.end])
    return "".join(safe), bool(merged)


def _exact_chunk(chunks, excerpt, page_text, source_hash):
    for chunk in chunks:
        if type(chunk) is not dict:
            raise _Rejected("KNOWLEDGE_INDEX_INVALID")
        page = chunk.get("page_number")
        if type(page) is not int or page != excerpt.page:
            continue
        text, chunk_id = chunk.get("text"), chunk.get("chunk_id")
        if (chunk.get("source_hash") != source_hash or type(text) is not str or not text
                or type(chunk_id) is not str or not _DIGEST.fullmatch(chunk_id)):
            raise _Rejected("KNOWLEDGE_INDEX_CHUNK_INVALID")
        start = chunk.get("start_char")
        if type(start) is not int or start < 0 or not page_text.startswith(text, start):
            # The legacy search uses a page lookup when parser offsets disagree.
            # A unique verbatim occurrence still provides an exact locator.
            start = page_text.find(text)
            if start < 0 or page_text.find(text, start + 1) >= 0:
                continue
        if start <= excerpt.start < excerpt.end <= start + len(text):
            return chunk_id
    raise _Rejected("KNOWLEDGE_CITATION_NOT_ON_PAGE")


def _hits(pages, chunks, grant, options):
    query, page, table, top_k = options
    matches = []
    seen = set()
    for excerpt in grant.excerpts:
        if type(excerpt) is not ReviewedExcerpt or type(excerpt.page) is not int or excerpt.page < 1:
            raise _Rejected("KNOWLEDGE_REVIEW_RANGE_INVALID")
        if page is not None and excerpt.page != page or table is not None and excerpt.table != table:
            continue
        page_text = pages.get(str(excerpt.page))
        text, redacted = _reviewed_text(excerpt, page_text)
        tokens = [token.group().casefold() for token in _TOKEN.finditer(text)]
        score = sum(tokens[i:i + len(query)] == query for i in range(len(tokens) - len(query) + 1))
        if not score:
            continue
        position = (excerpt.page, excerpt.start, excerpt.end, excerpt.table)
        if position in seen:
            raise _Rejected("KNOWLEDGE_REVIEW_RANGE_DUPLICATE")
        seen.add(position)
        chunk_id = _exact_chunk(chunks, excerpt, page_text, grant.source_sha256)
        paper = _PAPER.fullmatch(grant.source_id)
        source = f"https://arxiv.org/pdf/{paper[1]}" if paper else f"urn:evidence:{grant.source_id}"
        locator = f"{source}#page={excerpt.page}"
        if excerpt.table is not None:
            locator += f"&table={excerpt.table}"
        matches.append({
            "chunk_id": chunk_id, "page": excerpt.page, "table": excerpt.table, "locator": locator,
            "excerpt": text, "exact_text_offset": excerpt.start, "score": float(score), "redacted": redacted,
        })
    matches.sort(key=lambda hit: (-hit["score"], hit["page"], hit["exact_text_offset"], hit["table"] or ""))
    return matches[:top_k]


class EvidenceAccess:
    """Use injected, read-only dependencies. All public results are JSON-ready.

    verify(request, context) returns a source-bound EvidenceGrant or AccessDenial.
    read_index(source_id, revision_id) returns the stored QuantMind JSON text or
    None. Dependencies belong to the host and must never come from the request.
    """

    def __init__(
        self,
        verify: Callable[[AccessRequest, object], EvidenceGrant | AccessDenial],
        read_index: Callable[[str, str], str | None],
    ):
        self._verify = verify
        self._read_index = read_index

    def _authorize(self, request, context):
        try:
            grant = self._verify(request, context)
        except PermissionError:
            return None, _denied(request, AccessDenial.UPSTREAM_DENIED.value)
        except Exception:
            return None, _denied(request, "AUTHORIZATION_VERIFIER_FAILED")
        if isinstance(grant, AccessDenial):
            return None, _denied(request, grant.value)
        try:
            valid = (
                type(grant) is EvidenceGrant and grant.source_id == request.source_id
                and _identifier(grant.revision_id)
                and (request.revision_id is None or grant.revision_id == request.revision_id)
                and type(grant.operations) is frozenset and request.operation in grant.operations
                and grant.secret_ref == request.secret_ref
                and all(type(value) is str and _DIGEST.fullmatch(value)
                        for value in (grant.source_sha256, grant.index_sha256))
                and type(grant.excerpts) is tuple
            )
            if not valid:
                return None, _denied(request, "AUTHORIZATION_GRANT_MISMATCH")
            if _instant(grant.available_at) > _instant(request.decision_at):
                return None, _denied(request, "KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION")
        except (ValueError, OverflowError):
            return None, _denied(request, "AUTHORIZATION_GRANT_INVALID")
        verified = {"source_id": grant.source_id, "revision_id": grant.revision_id,
                    "decision_at": request.decision_at, "checked_at": request.checked_at}
        if request.secret_ref is not None:
            verified["secret_ref"] = request.secret_ref
        return grant, _receipt(request.operation, "allowed", None, **verified)

    def check_access(self, params, *, context, now) -> dict:
        """Record the runtime decision. The host alone handles secret values."""
        try:
            request = _request(params, "check_access", now, search=False)
        except _Rejected as error:
            return _receipt("check_access", "denied", str(error))
        _, receipt = self._authorize(request, context)
        return receipt

    def _search(self, operation, params, context, now):
        try:
            request = _request(params, operation, now, search=True)
            options = _search_options(params)
        except _Rejected as error:
            reason = str(error)
            return _result(_receipt(operation, "denied", reason), "denied", reason)
        grant, receipt = self._authorize(request, context)
        if grant is None:
            return _result(receipt, "denied", receipt["reason"])
        provenance = {
            "source_id": grant.source_id, "revision_id": grant.revision_id,
            "available_at": _instant(grant.available_at).isoformat(),
            "decision_at": request.decision_at, "source_sha256": grant.source_sha256,
            "index_sha256": grant.index_sha256,
        }
        try:
            body = self._read_index(grant.source_id, grant.revision_id)
        except PermissionError:
            denial = _denied(request, AccessDenial.UPSTREAM_DENIED.value)
            return _result(denial, "denied", denial["reason"])
        except Exception:
            return _result(receipt, "error", "KNOWLEDGE_INDEX_READ_FAILED", **provenance)
        if body is None:
            return _result(receipt, "missing_index", "KNOWLEDGE_INGEST_REQUIRED", **provenance)
        try:
            pages, chunks = _index_parts(body, grant)
            hits = _hits(pages, chunks, grant, options)
        except _Rejected as error:
            reason = str(error)
            status = "stale_index" if reason == "KNOWLEDGE_INDEX_STALE" else "error"
            return _result(receipt, status, reason, **provenance)
        return _result(receipt, "matches" if hits else "no_match",
                       None if hits else "KNOWLEDGE_NO_REVIEWED_MATCH", hits=hits, **provenance)

    def search(self, params, *, context, now) -> dict:
        """Return reviewed excerpts with the existing knowledge.search hit fields."""
        return self._search("search", params, context, now)

    def export(self, artifact, params, *, context, now) -> dict:
        """Authorize the destination and return allowlisted metadata in memory."""
        if type(artifact) is not str or artifact not in _EXPORTS:
            reason = "UNKNOWN_EXPORT_ARTIFACT"
            return _result(_receipt("export", "denied", reason), "denied", reason)
        result = self._search(f"export.{artifact}", params, context, now)
        return {
            **{key: result[key] for key in _EXPORT_FIELDS if key in result},
            "artifact": artifact,
            "hits": [{key: hit[key] for key in _EXPORT_HIT_FIELDS} for hit in result["hits"]],
        }
