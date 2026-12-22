"""Offline source admission, raw batch receipts and revision history.

The controller supplies the trusted catalog, grants, clock and reader. A
reader must honor the scope, validate its format and report the observed row
count and the digest pinned by its manifest. Locators come from the catalog.
"""

from collections.abc import Callable, Iterable, Mapping
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from hashlib import sha256
import json
import sqlite3
from threading import Lock


PURPOSES = ("research", "retention", "redistribution", "model_use")
READ_ERRORS = frozenset({
    "rate_limited", "quota_exhausted", "authentication_failed",
    "access_denied", "missing_file", "corrupt_file", "read_error",
})


def _text(value: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected a nonempty string")
    return value


def _day(value: str) -> str:
    if date.fromisoformat(value).isoformat() != value:
        raise ValueError("Expected YYYY-MM-DD")
    return value


def _instant(value: str) -> str:
    stamp = datetime.fromisoformat(_text(value))
    if stamp.utcoffset() is None:
        raise ValueError("Timestamp requires a UTC offset")
    return stamp.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _names(values: Iterable[str]) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)):
        raise ValueError("Expected a collection of names")
    names = tuple(sorted(_text(value) for value in values))
    if len(names) != len(set(names)):
        raise ValueError("Duplicate names")
    return names


def asset_catalog(
    assets: Iterable[Mapping],
    trusted_paths: Mapping[str, str],
    exists: Callable[[str], bool],
) -> dict:
    """Index declared assets. Only probe catalog paths, by exact asset ID.

    Each declaration contains asset_id and kind, with optional version,
    source_id, license_ref, evidence, coverage and count metadata.
    """
    index, by_kind, gaps = {}, {}, {}
    for asset in assets:
        asset_id, kind = _text(asset["asset_id"]), _text(asset["kind"])
        if asset_id in index:
            raise ValueError("Duplicate asset ID")
        locator = trusted_paths.get(asset_id)
        if locator is None:
            status, reason = "description_only", "no_catalog_path"
        else:
            try:
                found = exists(locator)
            except FileNotFoundError:
                found = False
            except OSError:
                found = None
            if found is True:
                status, reason = "available", None
            elif found is False:
                status, reason = "unavailable", "missing_path"
            else:
                status, reason = "unavailable", "path_check_failed"
        item = {
            key: deepcopy(asset[key])
            for key in ("version", "source_id", "license_ref", "evidence", "coverage", "count")
            if key in asset
        }
        item.update(asset_id=asset_id, kind=kind, path=locator, status=status, reason=reason)
        index[asset_id] = item
        by_kind.setdefault(kind, []).append(asset_id)
        if reason is not None:
            gaps[asset_id] = reason
    return {"assets": index, "by_kind": by_kind, "gaps": gaps}


@dataclass(frozen=True)
class ReadScope:
    """Exact projection and range. Empty partitions denote an unpartitioned dataset."""

    source_id: str
    dataset_id: str
    fields: tuple[str, ...]
    start_date: str
    end_date: str
    frequency: str
    partitions: tuple[str, ...] = ()

    def __post_init__(self):
        for name in (self.source_id, self.dataset_id, self.frequency):
            _text(name)
        object.__setattr__(self, "fields", _names(self.fields))
        object.__setattr__(self, "partitions", _names(self.partitions))
        if not self.fields or _day(self.start_date) > _day(self.end_date):
            raise ValueError("Invalid fields or date range")

    @property
    def dataset_key(self) -> tuple[str, str]:
        return self.source_id, self.dataset_id

    def covers(self, request: "ReadScope") -> bool:
        return (
            self.dataset_key == request.dataset_key
            and self.frequency == request.frequency
            and self.start_date <= request.start_date <= request.end_date <= self.end_date
            and set(request.fields) <= set(self.fields)
            and bool(request.partitions) == bool(self.partitions)
            and set(request.partitions) <= set(self.partitions)
        )


@dataclass(frozen=True)
class SourceLicense:
    scope: ReadScope
    terms_ref: str | None = None
    subscription: str = "unknown"
    valid_from: str | None = None
    valid_until: str | None = None
    research: bool | None = None
    retention: bool | None = None
    redistribution: bool | None = None
    model_use: bool | None = None

    def __post_init__(self):
        if self.subscription not in {"unknown", "active", "inactive", "not_required"}:
            raise ValueError("Unknown subscription state")
        if self.terms_ref is not None:
            _text(self.terms_ref)
        for attr in ("valid_from", "valid_until"):
            value = getattr(self, attr)
            if value is not None:
                object.__setattr__(self, attr, _instant(value))
        if self.valid_from and self.valid_until and self.valid_from >= self.valid_until:
            raise ValueError("Invalid license validity interval")
        if any(value is not None and type(value) is not bool
               for value in (getattr(self, purpose) for purpose in PURPOSES)):
            raise ValueError("Purpose permissions must be true, false or unknown")


def source_card(license: SourceLicense) -> dict:
    """Return recorded terms, individual restrictions and unresolved evidence."""
    card = asdict(license)
    pending = [key for key in ("terms_ref", "valid_from", "valid_until", *PURPOSES)
               if card[key] is None]
    if license.subscription == "unknown":
        pending.append("subscription")
    return {
        **card,
        "restrictions": [purpose for purpose in PURPOSES if card[purpose] is False],
        "pending": pending,
    }


def check_source_license(
    license: SourceLicense | None,
    scope: ReadScope,
    *,
    purpose: str,
    as_of: str,
) -> dict:
    """Decide from offline evidence at a trusted time; expiry is exclusive."""
    if purpose not in PURPOSES:
        raise ValueError("Unknown source purpose")
    at = _instant(as_of)
    if license is None or not license.scope.covers(scope):
        status = "missing_license" if license is None else "outside_license_scope"
    elif getattr(license, purpose) is False:
        status = "purpose_denied"
    elif license.subscription == "inactive":
        status = "subscription_inactive"
    elif not all((license.terms_ref, license.valid_from, license.valid_until,
                  getattr(license, purpose) is True, license.subscription != "unknown")):
        status = "license_unverified"
    elif not license.valid_from <= at < license.valid_until:
        status = "license_outside_validity"
    else:
        status = "allowed"
    return {
        "allowed": status == "allowed",
        "status": status,
        "purpose": purpose,
        "as_of": at,
        "terms_ref": license.terms_ref if license else None,
    }


class ReadFailure(Exception):
    """A reader's observed outcome; transport status and wait are optional."""

    def __init__(self, status, *, response_code=None, retry_after_seconds=None):
        if status not in READ_ERRORS:
            raise ValueError("Unknown reader failure")
        for value in (response_code, retry_after_seconds):
            if value is not None and (type(value) is not int or value < 0):
                raise ValueError("Invalid reader failure metadata")
        super().__init__(status)
        self.status = status
        self.response_code = response_code
        self.retry_after_seconds = retry_after_seconds


@dataclass(frozen=True)
class RawRead:
    body: bytes
    row_count: int
    expected_sha256: str


@dataclass(frozen=True)
class Publication:
    document_id: str
    version: str
    published_at: str
    available_at: str
    previous_version: str | None = None

    def __post_init__(self):
        _text(self.document_id)
        _text(self.version)
        if self.previous_version is not None:
            _text(self.previous_version)
            if self.previous_version == self.version:
                raise ValueError("A version cannot supersede itself")
        for attr in ("published_at", "available_at"):
            object.__setattr__(self, attr, _instant(getattr(self, attr)))
        if self.published_at > self.available_at:
            raise ValueError("Available time precedes publication")


def _encode(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _checksum(text: str) -> str:
    return sha256(text.encode()).hexdigest()


def _decode(text, checksum):
    if not isinstance(text, str) or _checksum(text) != checksum:
        raise ValueError("Corrupt source metadata")
    record = json.loads(text)
    record["scope"] = asdict(ReadScope(**record["scope"]))
    record["publication"] = asdict(Publication(**record["publication"]))
    if _encode(record) != text:
        raise ValueError("Noncanonical source metadata")
    return record


class _SQLiteStore:
    def __init__(self, connection):
        if not isinstance(connection, sqlite3.Connection):
            raise TypeError("Expected a trusted sqlite3.Connection")
        self.db = connection
        with self.transaction():
            self.db.execute("""CREATE TABLE IF NOT EXISTS source_intents (
                batch_id TEXT PRIMARY KEY NOT NULL, intent TEXT NOT NULL, checksum TEXT NOT NULL
            )""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS source_batches (
                seq INTEGER PRIMARY KEY, batch_id TEXT UNIQUE NOT NULL, chain_key TEXT NOT NULL,
                receipt TEXT NOT NULL, checksum TEXT NOT NULL, body BLOB NOT NULL
            )""")
            self.db.execute("""CREATE INDEX IF NOT EXISTS source_chain
                               ON source_batches(chain_key, seq)""")
            self.db.execute("""CREATE TABLE IF NOT EXISTS source_failures (
                seq INTEGER PRIMARY KEY, failure TEXT NOT NULL, checksum TEXT NOT NULL
            )""")

    @contextmanager
    def transaction(self):
        # RELEASE commits only an outermost savepoint. Never commit the caller's work.
        self.db.execute("SAVEPOINT source_operation")
        try:
            yield
            self.db.execute("RELEASE source_operation")
        except BaseException:
            if self.db.in_transaction:
                self.db.execute("ROLLBACK TO source_operation")
                self.db.execute("RELEASE source_operation")
            raise

    def bind(self, batch_id, scope, publication):
        intent = _encode([batch_id, asdict(scope), asdict(publication)])
        # Take the writer lock before checking for a hit or invoking the reader.
        self.db.execute("""INSERT INTO source_intents(batch_id, intent, checksum)
                           VALUES (?, ?, ?) ON CONFLICT(batch_id) DO NOTHING""",
                        (batch_id, intent, _checksum(intent)))
        stored, checksum = self.db.execute(
            "SELECT intent, checksum FROM source_intents WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if not isinstance(stored, str) or _checksum(stored) != checksum:
            raise ValueError("Corrupt source intent")
        return stored == intent

    def receipt(self, batch_id):
        row = self.db.execute(
            "SELECT receipt, checksum, chain_key FROM source_batches WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if row is None:
            return None
        text, checksum, key = row
        receipt = _decode(text, checksum)
        if (receipt["batch_id"] != batch_id or receipt["status"] != "acquired"
                or key != _encode([receipt["scope"], receipt["publication"]["document_id"]])):
            raise ValueError("Corrupt source batch")
        return receipt

    def body(self, receipt):
        row = self.db.execute(
            "SELECT body FROM source_batches WHERE batch_id = ? AND checksum = ?",
            (receipt["batch_id"], _checksum(_encode(receipt))),
        ).fetchone()
        if (row is None or type(row[0]) is not bytes or len(row[0]) != receipt["byte_count"]
                or sha256(row[0]).hexdigest() != receipt["sha256"]):
            raise ValueError("Corrupt source batch")
        return row[0]

    def chain(self, scope, document_id):
        projection = asdict(scope)
        key = _encode([projection, document_id])
        chain = {}
        rows = self.db.execute("""SELECT batch_id, receipt, checksum FROM source_batches
                                  WHERE chain_key = ? ORDER BY seq""", (key,))
        for batch_id, text, checksum in rows:
            receipt = _decode(text, checksum)
            pub = receipt["publication"]
            if (receipt["batch_id"] != batch_id or receipt["scope"] != projection
                    or pub["document_id"] != document_id or receipt["status"] != "acquired"):
                raise ValueError("Corrupt source chain")
            if pub["version"] not in chain and pub["previous_version"] != next(reversed(chain), None):
                raise ValueError("Corrupt source revision order")
            chain.setdefault(pub["version"], receipt)
        return chain

    def save(self, receipt, body):
        key = _encode([receipt["scope"], receipt["publication"]["document_id"]])
        text = _encode(receipt)
        self.db.execute("""INSERT INTO source_batches(batch_id, chain_key, receipt, checksum, body)
                           VALUES (?, ?, ?, ?, ?)""",
                        (receipt["batch_id"], key, text, _checksum(text), body))

    def fail(self, failure):
        text = _encode(failure)
        self.db.execute("INSERT INTO source_failures(failure, checksum) VALUES (?, ?)",
                        (text, _checksum(text)))

    def failures(self):
        rows = self.db.execute("SELECT failure, checksum FROM source_failures ORDER BY seq")
        return [_decode(*row) for row in rows]


class SourceBatches:
    """Raw batches with revision chains scoped to each document and projection.

    By default state is private to this instance. Supply one trusted SQLite
    connection per worker for persistence. An existing transaction stays under
    caller control, otherwise each operation commits independently. The caller
    closes the connection. The reader runs under a lock and must not reenter.
    A license lookup, when supplied in place of an iterable, is authoritative.
    """

    def __init__(
        self,
        trusted_paths: Mapping[tuple[str, str], str],
        licenses: Iterable[SourceLicense] | Callable[[tuple[str, str]], SourceLicense | None],
        reader: Callable[[str, ReadScope], RawRead],
        *,
        connection: sqlite3.Connection | None = None,
    ):
        self._paths = {key: _text(path) for key, path in trusted_paths.items()}
        if callable(licenses):
            self._lookup = licenses
        else:
            grants = {}
            for license in licenses:
                key = license.scope.dataset_key
                if key in grants:
                    raise ValueError("Duplicate dataset license")
                grants[key] = license
            self._lookup = grants.get
        self._store = _SQLiteStore(connection) if connection is not None else None
        self._reader = reader
        self._intents = {}
        self._batches = {}
        self._revisions = {}
        self._failures = []
        self._lock = Lock()

    def _permission(self, scope, purpose, at):
        grant = self._lookup(scope.dataset_key)
        decision = check_source_license(grant, scope, purpose=purpose, as_of=at)
        if decision["allowed"] and purpose != "retention":
            return check_source_license(grant, scope, purpose="retention", as_of=at)
        return decision

    def _chain(self, scope, document_id):
        if self._store:
            return self._store.chain(scope, document_id)
        return self._revisions.get((scope, document_id), {})

    def _receipt(self, batch_id):
        if self._store:
            return self._store.receipt(batch_id)
        batch = self._batches.get(batch_id)
        return batch[0] if batch else None

    def _fail(self, request, status, **evidence):
        failure = {**request, "status": status, **evidence}
        if self._store:
            self._store.fail(failure)
        else:
            self._failures.append(failure)
        return deepcopy(failure)

    def acquire(self, batch_id: str, scope: ReadScope, publication: Publication, *, at: str) -> dict:
        """Acquire once per batch ID. A failed read can retry the same intent."""
        _text(batch_id)
        at = _instant(at)
        request = {"batch_id": batch_id, "scope": asdict(scope),
                   "publication": asdict(publication), "attempted_at": at}
        intent = (scope, publication)
        with self._lock, self._store.transaction() if self._store else nullcontext():
            decision = self._permission(scope, "research", at)
            if not decision["allowed"]:
                return self._fail(request, decision["status"], permission=decision)
            locator = self._paths.get(scope.dataset_key)
            if locator is None:
                return self._fail(request, "source_not_cataloged")
            if publication.available_at > at:
                return self._fail(request, "publication_not_yet_available")
            if self._store:
                matches = self._store.bind(batch_id, scope, publication)
                # A different writer may have held the lock while a grant changed.
                decision = self._permission(scope, "research", at)
                if not decision["allowed"]:
                    return self._fail(request, decision["status"], permission=decision)
            else:
                matches = self._intents.setdefault(batch_id, intent) == intent
            if not matches:
                return self._fail(request, "batch_conflict")
            receipt = self._receipt(batch_id)
            if receipt is not None:
                if (receipt["scope"] != request["scope"]
                        or receipt["publication"] != request["publication"]):
                    raise ValueError("Corrupt source intent")
                if at < receipt["acquired_at"]:
                    return self._fail(request, "batch_not_yet_acquired")
                if self._store:
                    self._store.body(receipt)
                return deepcopy(receipt)

            chain_key = (scope, publication.document_id)
            chain = self._chain(*chain_key)
            prior = chain.get(publication.version)
            if prior is not None:
                if prior["publication"] != request["publication"]:
                    return self._fail(request, "source_drift", reason="publication_metadata_changed")
                if at < prior["acquired_at"]:
                    return self._fail(request, "batch_not_yet_acquired")
            else:
                head = next(reversed(chain), None)
                if publication.previous_version != head or (
                    head is not None and (
                        publication.available_at < chain[head]["publication"]["available_at"]
                        or publication.published_at < chain[head]["publication"]["published_at"]
                        or at < chain[head]["acquired_at"]
                    )
                ):
                    return self._fail(request, "revision_conflict")

            try:
                raw = self._reader(locator, scope)
            except ReadFailure as error:
                return self._fail(request, error.status, response_code=error.response_code,
                                  retry_after_seconds=error.retry_after_seconds)
            except PermissionError:
                return self._fail(request, "access_denied")
            except FileNotFoundError:
                return self._fail(request, "missing_file")
            except OSError:
                return self._fail(request, "read_error")

            if (not isinstance(raw, RawRead) or type(raw.body) is not bytes
                    or type(raw.row_count) is not int or raw.row_count < 0):
                return self._fail(request, "corrupt_file", reason="invalid_reader_result")
            digest = sha256(raw.body).hexdigest()
            if digest != raw.expected_sha256:
                return self._fail(request, "corrupt_file", reason="digest_mismatch")
            if prior and (digest != prior["sha256"] or raw.row_count != prior["row_count"]):
                return self._fail(request, "source_drift", expected_sha256=prior["sha256"],
                                  observed_sha256=digest, observed_row_count=raw.row_count)

            decision = self._permission(scope, "research", at)
            if not decision["allowed"]:
                return self._fail(request, decision["status"], permission=decision)
            receipt = {
                **request, "acquired_at": at, "status": "acquired", "sha256": digest,
                "row_count": raw.row_count, "byte_count": len(raw.body),
                "terms_ref": decision["terms_ref"],
            }
            if self._store:
                self._store.save(receipt, raw.body)
            else:
                self._batches[batch_id] = (receipt, raw.body)
                self._revisions.setdefault(chain_key, {}).setdefault(publication.version, receipt)
            return deepcopy(receipt)

    def failed_requests(self) -> list[dict]:
        with self._lock:
            if self._store:
                return self._store.failures()
            return deepcopy(self._failures)

    def revision_history(
        self, scope: ReadScope, document_id: str, *, available_by: str | None = None,
    ) -> list[dict]:
        """Return provenance metadata. A cutoff here uses availability, not receipt time."""
        cutoff = _instant(available_by) if available_by is not None else None
        with self._lock:
            chain = self._chain(scope, document_id)
            return deepcopy([item for item in chain.values()
                             if cutoff is None or item["publication"]["available_at"] <= cutoff])

    def _payload(self, batch_id, purpose, at):
        receipt = self._receipt(batch_id)
        if receipt is None:
            raise KeyError(batch_id)
        scope = ReadScope(**receipt["scope"])
        decision = self._permission(scope, purpose, at)
        if not decision["allowed"]:
            raise PermissionError(decision["status"])
        if at < receipt["acquired_at"]:
            raise PermissionError("batch_not_yet_acquired")
        if self._store:
            return self._store.body(receipt)
        return self._batches[batch_id][1]

    def read_with_receipt(self, batch_id: str, *, purpose: str, as_of: str) -> tuple[bytes, dict]:
        """Return provenance for the exact bytes authorized at read time."""
        at = _instant(as_of)
        with self._lock:
            data = self._payload(batch_id, purpose, at)
            receipt = self._receipt(batch_id)
            if receipt is None or sha256(data).hexdigest() != receipt["sha256"]:
                raise ValueError("batch receipt changed")
            return data, deepcopy(receipt)

    def read_batch(self, batch_id: str, *, purpose: str, as_of: str) -> bytes:
        at = _instant(as_of)
        with self._lock:
            return self._payload(batch_id, purpose, at)

    def public_report_payloads(self, batch_ids: Iterable[str], *, as_of: str) -> dict[str, bytes]:
        """Return a bundle's inputs after checking every redistribution permission."""
        at = _instant(as_of)
        keys = tuple(batch_ids)
        with self._lock:
            return {key: self._payload(key, "redistribution", at) for key in keys}
