"""Local, page-cited QuantMind ingestion and BM25 retrieval."""

import asyncio
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3


PAPER_ID = "arXiv:1601.00991v3"
PAPER_DIRECTORY = Path(
    "因子研究与量化选股/资料整理/全量因子指标目录_2026-12-01/literature/formulaic101"
)
PAPER = PAPER_DIRECTORY / "paper_1601.00991v3.pdf"
RECEIPT = PAPER_DIRECTORY / "source_receipt.json"
PDF_URL = "https://arxiv.org/pdf/1601.00991v3"
PDF_SHA = "1f9c21afe32dcb3ee77b31548acdaea00451fbfa1c0ee10c907867bcc736fce9"
RECEIPT_SHA = "5e2c953d559c14d4dd445b374f528d5e4b9b8530c80b5a48f6a83e9f56ee9ba5"
TITLE = "101 Formulaic Alphas"
DEFAULT_QUERY = "Alpha 1"
LICENSE = "project_local_research_evidence_only"


def _instant(value):
    if not isinstance(value, str):
        raise ValueError("KNOWLEDGE_DECISION_AT_INVALID")
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("KNOWLEDGE_DECISION_AT_MISSING_TIMEZONE")
    return result.astimezone(UTC)


def _source(project, params):
    if params.get("paper_id", PAPER_ID) != PAPER_ID:
        raise ValueError("KNOWLEDGE_PAPER_NOT_APPROVED")
    raw_receipt = (project / RECEIPT).read_bytes()
    if sha256(raw_receipt).hexdigest() != RECEIPT_SHA:
        raise ValueError("KNOWLEDGE_SOURCE_RECEIPT_CHANGED")
    evidence = json.loads(raw_receipt)
    if evidence["url"] != PDF_URL or evidence["sha256"] != PDF_SHA:
        raise ValueError("KNOWLEDGE_SOURCE_RECEIPT_CHANGED")
    cutoff = _instant(params.get("as_of", params.get("decision_at", datetime.now(UTC).isoformat())))
    known = _instant(evidence["downloaded_at_utc"])
    if cutoff < known or cutoff > datetime.now(UTC):
        raise ValueError("KNOWLEDGE_SOURCE_UNAVAILABLE_AT_DECISION")
    return known, cutoff


def _connection(work, *, readonly=False):
    root = work.parent / "knowledge"
    if readonly:
        db = root / "papers.sqlite3"
        if not db.is_file():
            raise ValueError("KNOWLEDGE_INGEST_REQUIRED")
        return sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)
    root.mkdir(mode=0o700, exist_ok=True)
    return sqlite3.connect(root / "papers.sqlite3")


def _tokenize(value: str) -> list[str]:
    return re.findall(r"\w+|[^\w\s]", value, re.UNICODE)


async def _parse(raw, known):
    from llama_index.core import Settings
    from quantmind.knowledge import (
        PaperBoundingBox,
        PaperPageInput,
        PaperParsedBlock,
        PaperSourceFacts,
        PaperSourceRevision,
    )
    from quantmind.preprocess.format.pdf import parse_pdf
    from quantmind.rag.document import chunk_parsed_document

    # Explicit tokenizer prevents the generic LlamaIndex tokenizer from
    # retrieving an encoding table on first use.
    Settings.tokenizer = _tokenize
    document = await parse_pdf(raw)
    if document.source_hash != PDF_SHA or len(document.pages) != 22:
        raise ValueError("KNOWLEDGE_PHYSICAL_PAGE_SET_CHANGED")
    pages = [
        PaperPageInput(
            page_number=page.page_number,
            width=page.width,
            height=page.height,
            text=page.text,
            blocks=tuple(
                PaperParsedBlock(
                    text=block.text,
                    bbox=PaperBoundingBox(**asdict(block.bbox)),
                    font_name=block.font_name,
                    font_size=block.font_size,
                    confidence=block.confidence,
                )
                for block in page.blocks
            ),
        )
        for page in document.pages
    ]
    revision = PaperSourceRevision.from_parsed(
        facts=PaperSourceFacts(
            kind="local",
            uri=PDF_URL,
            media_type="application/pdf",
            raw_bytes=raw,
            fetched_at=known,
            available_at=known,
            title=TITLE,
            arxiv_id="1601.00991v3",
        ),
        source_hash=document.source_hash,
        parser_name=document.parser_name,
        parser_version=document.parser_version,
        cleanup_version=document.cleanup_version,
        pages=pages,
    )
    chunks = chunk_parsed_document(document)
    if not chunks or any(chunk.source_hash != PDF_SHA for chunk in chunks):
        raise ValueError("KNOWLEDGE_INDEX_SOURCE_MISMATCH")
    return {
        "source_id": PAPER_ID,
        "source_uri": PDF_URL,
        "input_path": PAPER.as_posix(),
        "source_sha256": PDF_SHA,
        "source_receipt_sha256": RECEIPT_SHA,
        "published_at": None,
        "publication_version_date": "2016-03-18",
        "available_at": known.isoformat(),
        "received_at": known.isoformat(),
        "permission": LICENSE,
        "revision_id": str(revision.id),
        "parser": document.parser_name,
        "parser_version": document.parser_version,
        "page_count": len(document.pages),
        "chunk_count": len(chunks),
    }, [asdict(chunk) for chunk in chunks], {
        page.page_number: page.text for page in document.pages
    }


def ingest(project: Path, params: dict, work: Path) -> dict:
    known, cutoff = _source(project, params)
    raw = (project / PAPER).read_bytes()
    if sha256(raw).hexdigest() != PDF_SHA:
        raise ValueError("KNOWLEDGE_SOURCE_HASH_CHANGED")
    manifest, chunks, pages = asyncio.run(_parse(raw, known))
    payload = json.dumps(
        {"manifest": manifest, "chunks": chunks, "pages": pages},
        sort_keys=True,
        ensure_ascii=False,
    )
    digest = sha256(payload.encode()).hexdigest()
    revision = manifest["revision_id"]
    with closing(_connection(work)) as db, db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS paper_revision (
                revision_id TEXT PRIMARY KEY,
                source_id TEXT NOT NULL UNIQUE,
                index_sha256 TEXT NOT NULL,
                body TEXT NOT NULL
            )"""
        )
        db.execute(
            "INSERT INTO paper_revision VALUES (?, ?, ?, ?) ON CONFLICT(revision_id) DO NOTHING",
            (revision, PAPER_ID, digest, payload),
        )
        if db.execute(
            "SELECT index_sha256, body FROM paper_revision WHERE revision_id = ?", (revision,)
        ).fetchone() != (digest, payload):
            raise ValueError("KNOWLEDGE_REVISION_CONFLICT")
    return {
        **manifest,
        "decision_at": cutoff.isoformat(),
        "index_sha256": digest,
        "consumer": "01",
        "method": "QuantMind physical-page PDF parsing and chunking",
        "limitations": ["No remote embedding, model-generated summary, or formal factor extraction was used."],
    }


def search(project: Path, params: dict, work: Path) -> dict:
    from quantmind.preprocess.format.pdf import BoundingBox
    from quantmind.rag.document import ParsedChunk, retrieve_parsed_document

    known, cutoff = _source(project, params)
    query = params.get("query", DEFAULT_QUERY)
    if not isinstance(query, str) or not 1 <= len(query.strip()) <= 300:
        raise ValueError("KNOWLEDGE_QUERY_INVALID")
    index = work.parent / "knowledge" / "papers.sqlite3"
    if not index.is_file():
        raise ValueError("KNOWLEDGE_INGEST_REQUIRED")
    with closing(_connection(work, readonly=True)) as db:
        row = db.execute(
            "SELECT revision_id, index_sha256, body FROM paper_revision WHERE source_id = ?", (PAPER_ID,)
        ).fetchone()
    if row is None:
        raise ValueError("KNOWLEDGE_INGEST_REQUIRED")
    revision, digest, body = row
    if sha256(body.encode()).hexdigest() != digest:
        raise ValueError("KNOWLEDGE_INDEX_HASH_CHANGED")
    indexed = json.loads(body)
    manifest = indexed["manifest"]
    if (
        manifest["source_sha256"] != PDF_SHA
        or manifest["revision_id"] != revision
        or _instant(manifest["available_at"]) != known
        or sha256((project / PAPER).read_bytes()).hexdigest() != PDF_SHA
    ):
        raise ValueError("KNOWLEDGE_INDEX_SOURCE_MISMATCH")
    chunks = tuple(
        ParsedChunk(
            **{
                **chunk,
                "block_boxes": tuple(BoundingBox(**box) for box in chunk["block_boxes"]),
                "image_paths": tuple(chunk["image_paths"]),
            }
        )
        for chunk in indexed["chunks"]
    )
    # A named alpha is an exact document locator. "Alpha 1" must not match
    # "Alpha 11" solely because both tokens occur somewhere on that page.
    formula = re.fullmatch(r"\s*alpha\s*#?\s*([1-9][0-9]{0,2})\s*", query, re.IGNORECASE)
    marker = (
        re.compile(r"\balpha\s*#?\s*" + formula[1] + r"\s*:", re.IGNORECASE)
        if formula else None
    )
    if marker:
        chunks = tuple(chunk for chunk in chunks if marker.search(chunk.text))
    hits = []
    for hit in retrieve_parsed_document(chunks, query, top_k=3):
        if hit.score <= 0:
            continue
        chunk = hit.chunk
        physical_page = indexed["pages"][str(chunk.page_number)]
        offset = physical_page.find(chunk.text)
        if offset < 0:
            compact_page = " ".join(physical_page.split())
            if " ".join(chunk.text.split()) not in compact_page:
                raise ValueError("KNOWLEDGE_CITATION_NOT_ON_PAGE")
        match = marker.search(chunk.text) if marker else None
        excerpt_start = match.start() if match else 0
        hits.append(
            {
                "chunk_id": chunk.chunk_id,
                "page": chunk.page_number,
                "locator": f"{PDF_URL}#page={chunk.page_number}",
                "excerpt": chunk.text[excerpt_start : excerpt_start + 140],
                "exact_text_offset": offset + excerpt_start if offset >= 0 else None,
                "score": hit.score,
            }
        )
    return {
        **manifest,
        "decision_at": cutoff.isoformat(),
        "index_sha256": digest,
        "query": query,
        "hits": hits,
        "status": "matches" if hits else "no_match",
        "consumer": "01",
        "method": "QuantMind BM25 from reopened local page index",
        "limitations": ["Lexical retrieval only. Page citations are evidence for human review."],
    }
