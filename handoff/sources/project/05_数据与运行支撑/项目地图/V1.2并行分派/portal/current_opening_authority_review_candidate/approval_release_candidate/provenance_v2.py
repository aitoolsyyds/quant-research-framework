"""Check an explicit human response to an exact 03 application without minting user evidence."""
from hashlib import sha256
import json
from pathlib import Path
from uuid import UUID

from issuer import CONTROL, document, instant, require

NATIVE_ROOT = Path("/Users/LOCAL_USER/.codex/sessions")
LIMIT = 1_000_000
CONFIRMATIONS = frozenset({
    "确认", "同意", "授权", "全部授权", "按上述范围执行", "批准该模拟运行", "批准此次模拟运行",
})
PRESENTED_FIELDS = (
    ("03 模拟运行草案 SHA-256 ", None), ("运行 ID ", "run_id"), ("策略范围 ", "policy_scope"),
    ("策略 ID ", "strategy_id"), ("USD 模拟初始现金 ", "initial_cash"), ("费率 bps ", "fee_bps"),
    ("首日 ", "first_session"), ("首决策时间 ", "first_decision_at"), ("用途 ", "purpose"),
)


def presentation(application, expected):
    """Return the human-readable application summary that binds the reviewed version."""
    display = "\n".join(prefix + str(application[key] if key else expected) for prefix, key in PRESENTED_FIELDS)
    if application["purpose"] == "opening_execution" and "execution_review" in application:
        review = application["execution_review"]
        details = (
            ("01 原生证据发布方", "01"), ("02 目标发布方", "02"), ("02 独立审核方", "02_reviewer"),
            ("05 行情发布方", "05"), ("05 原始接收方", "05_ingestor"), ("05 原始来源", "05_source"),
            ("05 原始盘口", "05_feed"), ("05 许可起点", "05_license_valid_from"), ("05 许可截止", "05_license_valid_until"),
            ("05 许可 SHA-256", "05_license_sha256"), ("01 授权 SHA-256", "01_authority_sha256"),
            ("发布方授权 SHA-256", "publisher_authority_sha256"),
        )
        window = review["window"]
        display += "\n范围 首个交易日普通股纸面开盘\n开盘 " + window["open_at"] + "\n当日收盘 " + window["close_at"]
        display += "\n" + "\n".join(label + " " + json.dumps(review[key], ensure_ascii=False) for label, key in details)
    return display


def message(row, role):
    payload = row.get("payload", {})
    if (row.get("type"), payload.get("type"), payload.get("role")) != ("response_item", "message", role):
        return None
    if role == "assistant" and not (payload.get("channel") == "final" or payload.get("phase") == "final_answer"):
        return None
    if role == "user":
        meta = row.get("metadata", {})
        retained = meta.get("retained_source", {})
        passthrough = payload.get("internal_chat_message_metadata_passthrough") or {}
        origins = passthrough.get("content_item_metadata", [])
        if (meta.get("client_authored") is not False or retained.get("complete") is not True
                or retained.get("id", {}).get("role") != "user" or not origins
                or any(item.get("provenance", {}).get("type") != "user" for item in origins)):
            return None
    kinds = {"assistant": "output_text", "user": "input_text"}
    content = payload.get("content", [])
    if len(content) == 1 and content[0].get("type") == kinds[role] and isinstance(content[0].get("text"), str):
        return content[0]["text"]


def exact_decision(presented, approved, application, expected, at):
    require(document(application)[1] == expected, "OPENING_APPROVAL_DRAFT_SHA_DOES_NOT_MATCH")
    shown = (message(presented, "assistant") or "").strip()
    require(shown == presentation(application, expected), "OPENING_APPROVAL_WRONG_PRESENTED_APPLICATION")
    user = (message(approved, "user") or "").strip().removesuffix("。")
    require(user in CONFIRMATIONS or user == f"批准模拟运行 {expected}",
            "OPENING_APPROVAL_EXPLICIT_NATIVE_USER_DECISION_REQUIRED")
    require(instant(application["created_at"]) <= instant(presented["timestamp"]) <= instant(approved["timestamp"])
            <= instant(at) < instant(application["first_decision_at"]), "OPENING_APPROVAL_CLOCK_TOO_LATE_OR_INVALID")
    return approved["timestamp"]


def conversation_context(between, after):
    def is_user(row):
        payload = row.get("payload", {})
        return (row.get("type"), payload.get("type"), payload.get("role")) == ("response_item", "message", "user")

    # An intervening user role counts even when its provenance is unknown.
    require(not any(is_user(row) or message(row, "assistant") is not None for row in between),
            "OPENING_APPROVAL_NATIVE_CONTEXT_SUPERSEDED")
    require(not any(is_user(row) for row in after), "OPENING_APPROVAL_NATIVE_LATER_USER_INSTRUCTION")


def verify_control(conversation, application, expected, at):
    """Pure test seam. This type can only yield an explicitly private approval."""
    require(conversation["scope"] == CONTROL and conversation["source"] == "isolated_memory_control"
            and application["scope"] == CONTROL, "OPENING_APPROVAL_WRONG_SOURCE")
    require(conversation["presented_session"] == conversation["approved_session"] == conversation["session_id"],
            "OPENING_APPROVAL_WRONG_OR_SUPERSEDED_CHAT")
    conversation_context(conversation["before_reply"], conversation["after_reply"])
    approved_at = exact_decision(conversation["presented"], conversation["approved"], application, expected, at)
    return {"kind": "ISOLATED_MEMORY_CONTROL_ONLY", "authorized_at": approved_at,
            "session_id": conversation["session_id"], "presentation_sha256": document(conversation["presented"])[1],
            "confirmation_sha256": document(conversation["approved"])[1]}


def native_row(stream, path, ref):
    require(set(ref) == {"path", "offset", "length", "sha256"} and ref["path"] == str(path)
            and type(ref["offset"]) is int and ref["offset"] >= 0 and type(ref["length"]) is int
            and 0 < ref["length"] <= LIMIT, "OPENING_APPROVAL_NATIVE_EVIDENCE_EXTENT")
    if ref["offset"]:
        stream.seek(ref["offset"] - 1)
        require(stream.read(1) == b"\n", "OPENING_APPROVAL_NATIVE_LINE_BOUNDARY")
    stream.seek(ref["offset"])
    raw = stream.read(ref["length"])
    require(raw.endswith(b"\n") and sha256(raw).hexdigest() == ref["sha256"], "OPENING_APPROVAL_NATIVE_EVIDENCE_HASH")
    return json.loads(raw)


def verify_native_read_only(receipt, application, expected, *, expected_session, at):
    """Read the original retained desktop source. There is deliberately no native publish action."""
    require(str(UUID(expected_session)) == expected_session and receipt["session_id"] == expected_session,
            "OPENING_APPROVAL_WRONG_NATIVE_CHAT")
    presented, approved = receipt["assistant"], receipt["user"]
    path = Path(presented["path"])
    require(path.is_absolute() and path.resolve() == path and path.is_relative_to(NATIVE_ROOT.resolve())
            and path.suffix == ".jsonl" and path.name.endswith(expected_session + ".jsonl")
            and presented["path"] == approved["path"] and presented["offset"] + presented["length"] <= approved["offset"],
            "OPENING_APPROVAL_WRONG_NATIVE_SOURCE")
    with path.open("rb") as stream:
        metadata = json.loads(stream.readline(LIMIT))
        require(metadata.get("type") == "session_meta" and metadata.get("payload", {}).get("id") == expected_session,
                "OPENING_APPROVAL_NATIVE_SESSION_METADATA_REQUIRED")
        first = native_row(stream, path, presented)
        user = native_row(stream, path, approved)
        stream.seek(presented["offset"] + presented["length"])
        extent = approved["offset"] - stream.tell()
        require(0 <= extent <= LIMIT, "OPENING_APPROVAL_NATIVE_CONTEXT_TOO_LONG")
        context = stream.read(extent)
        stream.seek(approved["offset"] + approved["length"])
        tail = stream.read(LIMIT + 1)
        require(len(tail) <= LIMIT, "OPENING_APPROVAL_NATIVE_FRESHNESS_UNKNOWN")
    conversation_context(
        (json.loads(line) for line in context.splitlines()),
        (json.loads(line) for line in tail.splitlines()),
    )
    authorized = exact_decision(first, user, application, expected, at)
    return {"kind": "native_human_exact_version_read_only", "authorized_at": authorized,
            "session_id": expected_session, "assistant": presented, "user": approved}
