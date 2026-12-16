"""Read a single research snapshot. Verify the supplied ranks without publishing or executing.

The caller supplies the approved calendar cut, version and board independently.
The provider remains responsible for data provenance and score calculation.
"""
import argparse
from bisect import bisect_left, bisect_right
import json
import math
import sys
import os
import stat
from hashlib import file_digest, sha256
from pathlib import Path
from html import escape

from domains.control.contracts import digest, _hash, _fields, _require, _text, _time

BOARDS = {
    "long": {"momentum_12_1": "12–1 个月动量", "gross_profit_assets": "毛利／总资产",
             "equal_weight": "动量与毛利／总资产等权"},
    "short": {"roc10_trend": "10 日 ROC 追涨", "roc10_reversal": "10 日 ROC 反转"},
}
HEADER = "schema line variant as_of source_version method_status status coverage rows"
ROW = "security_id ticker rank score reason risk"
LIMIT = 256 * 1024


def _unique(pairs):
    result = dict(pairs)
    _require(len(result) == len(pairs), "DUPLICATE_KEY")
    return result


def _number(value):
    _require(type(value) in (float, int) and 0 <= value <= sys.float_info.max
             and math.isfinite(value), "WATCH_NUMBER")
    return value


def _validate_row(row, rank, previous):
    _fields(row, ROW.split())
    sid = _text(row["security_id"])
    _text(row["ticker"])
    _text(row["reason"])
    score = _number(row["score"])
    _require(score <= 100 and type(row["rank"]) is int and row["rank"] == rank, "WATCH_RANK")
    key = (-score, sid)
    _require(previous is None or previous < key, "WATCH_ORDER")
    _fields(row["risk"], ("natr14",))
    if row["risk"]["natr14"] is not None:
        _number(row["risk"]["natr14"])
    return key


def _validate(data, *, line, variant, as_of, source_version):
    _fields(data, HEADER.split())
    _require(data["schema"] == "research-watch-v3" and data["method_status"] == "unverified",
             "WATCH_ONLY")
    _require(_text(line) in BOARDS and _text(variant) in BOARDS[line]
             and (line, variant) == (data["line"], data["variant"]), "WATCH_BOARD")
    _require(_text(source_version) == data["source_version"]
             and _time(as_of) == _time(data["as_of"]), "WATCH_SOURCE")
    coverage, rows = data["coverage"], data["rows"]
    _fields(coverage, ("eligible", "scored"))
    eligible, scored = coverage["eligible"], coverage["scored"]
    _require(type(eligible) is type(scored) is int and 0 < eligible and 0 <= scored <= eligible, "WATCH_COVERAGE")
    _require(type(rows) is list and data["status"] in ("research_only", "insufficient"), "WATCH_STATUS")
    if data["status"] == "insufficient":
        _require(scored == 0 and not rows, "INSUFFICIENT_MUST_BE_EMPTY")
    else:
        _require(0 < len(rows) == min(scored, 20), "WATCH_COUNT")

    previous = None
    seen = set()
    for rank, row in enumerate(rows, 1):
        previous = _validate_row(row, rank, previous)
        _require(previous[1] not in seen, "WATCH_DUPLICATE")
        seen.add(previous[1])


def _load(path, root, pin, limit, identities):
    """Open only direct, single-link files on the approved volume."""
    _hash(pin)
    _require(path.is_relative_to(root) and ".." not in path.parts, "WATCH_PATH")
    try:
        _require(path.resolve(strict=True) == path, "WATCH_PATH")
    except FileNotFoundError as exc:
        raise ValueError("WATCH_FILE_MISSING") from exc
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW), "rb") as stream:
        st = os.fstat(stream.fileno())
        _require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_dev == root.stat().st_dev
                 and st.st_size > 0 and (limit is None or st.st_size <= limit), "WATCH_FILE")
        if limit is None:
            _require(file_digest(stream, "sha256").hexdigest() == pin, "WATCH_CHANGED")
            identities[path] = st
            return
        raw = stream.read(limit + 1)
        _require(len(raw) == st.st_size and sha256(raw).hexdigest() == pin, "WATCH_CHANGED")
        identities[path] = st
    return json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)


SIGNALS = {"long": ("JKP153:ret_12_1", "JKP153:gp_at"), "short": ("TALIB::ROC",)}


def _expected_exclusions(inputs, line, cut):
    """Check eligibility against the pinned pool, independent of each published ranking."""
    signals = SIGNALS[line]
    allowed = {"security_id", "ticker", "available_at", "excluded", "TALIB::NATR", *signals}
    excluded = {}
    for sid, row in inputs.items():
        _require(row.keys() <= allowed, "WATCH_FIELDS")
        if row.get("excluded") is not None:
            reason = _text(row["excluded"])
            _require(all(row.get(k) is None for k in (*signals, "TALIB::NATR")), "WATCH_INPUT")
            excluded[sid] = reason
        elif not isinstance(row.get("ticker"), str) or not row["ticker"].strip():
            excluded[sid] = "代码待核"
        elif not row.get("available_at") or _time(row["available_at"]) > cut:
            excluded[sid] = "输入晚到或无时间"
        elif any(row.get(k) is None for k in signals):
            excluded[sid] = "同池比较缺项"
        else:
            _require(all(type(row[k]) in (float, int) and math.isfinite(row[k]) for k in signals),
                     "WATCH_INPUT")
    return excluded


def _gap_counts(excluded):
    """Report only fixed categories once per pool. Never expose issuer IDs or free text."""
    counts = {}
    for reason in excluded.values():
        label = reason if reason in ("代码待核", "输入晚到或无时间", "同池比较缺项", "缺输入") else "其他排除"
        counts[label] = counts.get(label, 0) + 1
    return counts


REASONS = {
    "momentum_12_1": "动量百分位", "gross_profit_assets": "毛利／总资产百分位",
    "equal_weight": "两项百分位等权", "roc10_trend": "ROC 追涨百分位",
    "roc10_reversal": "ROC 反转百分位",
}


def _check_scores(variant, full, inputs):
    """Check the frozen exporter against the admitted population, including ties."""
    fields = SIGNALS["long" if variant in BOARDS["long"] else "short"]
    if variant != "equal_weight":
        fields = (fields[1] if variant == "gross_profit_assets" else fields[0],)
    columns = {field: sorted(inputs[row["security_id"]][field] for row in full) for field in fields}
    size = len(full)
    for row in full:
        source = inputs[row["security_id"]]
        twice_rank = 0
        for field, values in columns.items():
            value = source[field]
            # Twice the mean one-based rank across the tie interval.
            total = bisect_left(values, value) + bisect_right(values, value) + 1
            twice_rank += 2 * (size + 1) - total if variant == "roc10_reversal" else total
        _require(row["score"] == 50 * twice_rank / (size * len(fields)), "WATCH_SCORE")
        suffix = "，前20观察" if row["rank"] <= 20 else "，展示范围外"
        _require(row["reason"] == REASONS[variant] + suffix, "WATCH_REASON")


def _validate_full(data, archive, inputs, excluded):
    _fields(archive, ("full", "excluded"))
    full, reasons = archive["full"], archive["excluded"]
    _require(type(full) is list and type(reasons) is dict and reasons == excluded, "WATCH_EXCLUSIONS")
    _require(data["coverage"] == dict(eligible=len(inputs), scored=len(full))
             and digest(data["rows"]) == digest(full[:20]), "WATCH_TOP")
    remaining = set(inputs)
    previous = None
    for n, row in enumerate(full, 1):
        key = _validate_row(row, n, previous)
        sid = key[1]
        _require(sid in remaining, "WATCH_DUPLICATE")
        remaining.remove(sid)
        original = inputs[sid]
        _require(row["ticker"] == original["ticker"]
                 and digest(row["risk"]["natr14"]) == digest(original.get("TALIB::NATR")), "WATCH_INPUT")
        previous = key
    _require(remaining == reasons.keys(), "WATCH_EXCLUSIONS")
    _check_scores(data["variant"], full, inputs)


def _qualification(root, binding, plan, inputs, excluded, seen, now):
    """Cross-check the independently pinned 07A proof, never a claim from the board."""
    _fields(binding, ("proof", "proof_sha256"))
    folder = root / "金融数据中心/00_执行管理"
    path = Path(_text(binding["proof"]))
    _require(path.is_relative_to(folder / "V3.1当期资格"), "WATCH_PROOF_PATH")
    proof = _load(path, root, binding["proof_sha256"], 64 * 1024 * 1024, seen)
    _fields(proof, ("line as_of source_version scope input_sha256 tasks universe_complete records "
                    "valid_until evidence_sha256").split())
    cut, expiry = _time(plan["as_of"]), _time(proof["valid_until"])
    _require(cut <= _time(now) < expiry and proof["scope"] == "current"
             and proof["universe_complete"] is True and inputs
             and all(proof[k] == plan[k] for k in ("line", "as_of", "source_version", "input_sha256")),
             "WATCH_PROOF_SCOPE")
    # The V3.1 qualification and frozen V3.0 export use different task registries.
    _load(folder / "V3.1任务.json", root, proof["tasks"], None, seen)
    _load(folder / "V3.0任务.json", root, plan["task"], None, seen)
    refs = proof["evidence_sha256"]
    _require(type(refs) is dict and refs, "WATCH_EVIDENCE")
    for name, pin in refs.items():
        ref = Path(_text(name))
        _require(ref.is_relative_to(folder) and ref != path, "WATCH_EVIDENCE")
        _load(ref, root, pin, None, seen)

    def actual(item):
        _fields(item, ("grade", "actual_at"))
        _require(item["grade"] == "A" and _time(item["actual_at"]) <= cut, "WATCH_GRADE")
        return _time(item["actual_at"])

    records = proof["records"]
    _fields(records, inputs)
    for sid, row in inputs.items():
        evidence = records[sid]
        _fields(evidence, ("ticker", "reason", "signals", "risk"))
        _require(evidence["ticker"] == row["ticker"] and evidence["reason"] == row.get("excluded"),
                 "WATCH_PROOF_RECORD")
        if sid in excluded:
            _require(row.get("excluded") == excluded[sid], "WATCH_PROOF_EXCLUSION")
            continue
        signals = evidence["signals"]
        _fields(signals, SIGNALS[plan["line"]])
        _require(max(actual(v) for v in signals.values()) == _time(row["available_at"]), "WATCH_CLOCK")
        if row.get("TALIB::NATR") is not None:
            actual(evidence["risk"])
    return expiry


def _verify_files(identities):
    for path, st in identities.items():
        end = path.lstat()
        _require(path.resolve(strict=True) == path and os.path.samestat(st, end) and end.st_nlink == 1
                 and (end.st_size, end.st_mtime_ns, end.st_ctime_ns) ==
                 (st.st_size, st.st_mtime_ns, st.st_ctime_ns), "WATCH_CHANGED")


def read_line(root, plan, *, line, cutoff, qualification=None, now=None, checks=None):
    """The host pins the input and reviewed manifest independently of the export."""
    _fields(plan, "task adapter input_sha256 source line as_of source_version manifest_sha256".split())
    _require(_text(line) in BOARDS and line == plan["line"], "WATCH_LINE")
    cut = _time(plan["as_of"])
    _require(cut <= _time(cutoff), "WATCH_FUTURE")
    _hash(plan["adapter"])
    _hash(plan["task"])
    version = _text(plan["source_version"])
    base = root / "因子历史库/研究与榜单/V3.0"
    source = Path(_text(plan["source"]))
    _require(source.is_relative_to(base / "输入"), "WATCH_POOL")
    identities = {}
    pool = _load(source, root, plan["input_sha256"], 64 * 1024 * 1024, identities)
    _fields(pool, "line as_of source_version expected_ids rows purpose".split())
    _require(pool["purpose"] == "research_only" and all(pool[k] == plan[k] for k in
             ("line", "as_of", "source_version")), "WATCH_POOL")
    ids, rows = pool["expected_ids"], pool["rows"]
    _require(type(ids) is list and type(rows) is list and all(type(r) is dict for r in rows))
    inputs = {_text(r["security_id"]): r for r in rows}
    _require(len(ids) == len(inputs) == len(rows) and set(ids) == inputs.keys(), "WATCH_UNIVERSE")
    excluded = _expected_exclusions(inputs, line, cut)
    if qualification is not None:
        _require(type(checks) is dict, "WATCH_RECHECK")
        expiry = _qualification(root, qualification, plan, inputs, excluded, identities, now)
    fingerprint = dict(plan)
    manifest_pin = fingerprint.pop("manifest_sha256")
    tag = sha256(json.dumps(fingerprint, ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    folder = base / "观察" / line / plan["as_of"][:10] / tag
    manifest = _load(folder / "来源.json", root, manifest_pin, LIMIT, identities)
    _require(type(manifest) is dict)
    files = manifest.pop("files")
    _require(manifest == fingerprint, "WATCH_PROVENANCE")
    _fields(files, {name + suffix for name in BOARDS[line] for suffix in (".json", "-全榜.json")})
    boards = []
    for name, label in BOARDS[line].items():
        short, full = name + ".json", name + "-全榜.json"
        packet = _load(folder / short, root, files[short], LIMIT, identities)
        archive = _load(folder / full, root, files[full], 32 * 1024 * 1024, identities)
        _validate(packet, line=line, variant=name, as_of=plan["as_of"], source_version=version)
        _validate_full(packet, archive, inputs, excluded)
        boards.append(dict(title=label, rows=packet["rows"], status=packet["status"], coverage=packet["coverage"]))
    _verify_files(identities)
    if qualification is not None:
        def recheck(at):
            _verify_files(identities)
            _require(_time(at) < expiry, "WATCH_EXPIRED")
        checks[line] = recheck
    return dict(status="research_only", as_of=plan["as_of"], source_version=version,
                gaps=_gap_counts(excluded), boards=boards)


def preview(raw, *, line, variant, as_of, source_version):
    """Render plain research evidence as escaped HTML. Invalid input yields no board."""
    _require(type(raw) in (str, bytes) and len(raw) <= LIMIT, "WATCH_SIZE")
    if type(raw) is str:
        _require(len(raw.encode("utf-8")) <= LIMIT, "WATCH_SIZE")
    try:
        data = json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw,
                          object_pairs_hook=_unique)
    except RecursionError as error:
        raise ValueError("WATCH_DEPTH") from error
    _validate(data, line=line, variant=variant, as_of=as_of, source_version=source_version)
    eligible, scored = data["coverage"]["eligible"], data["coverage"]["scored"]
    rows = data["rows"]
    rendered = []
    for row in rows:
        rank, sid, ticker, score, reason = (row[k] for k in ("rank", "security_id", "ticker", "score", "reason"))
        risk = row["risk"]["natr14"]
        risk_text = "缺失" if risk is None else str(risk)
        cells = (rank, sid, ticker, score, reason, risk_text)
        rendered.append("<tr>" + "".join(f"<td>{escape(str(x))}</td>" for x in cells) + "</tr>")

    title = ("长线月末" if line == "long" else "短线每日") + " · " + BOARDS[line][variant]
    header = (f'<section><h2>{title}</h2><strong>仅供研究观察 · 方法尚未验证</strong>'
              f'<p>截至 {escape(data["as_of"])} · 来源版本 {escape(source_version)}</p>'
              f'<p>已评分 {scored} / 符合条件 {eligible} · 展示 {len(rows)} 条</p>')
    if not rows:
        return header + "<p>资料不足，暂无观察名单。</p></section>"
    columns = "<th>名次</th><th>证券 ID</th><th>代码</th><th>百分位分</th><th>理由</th><th>风险 NATR14</th>"
    return header + f"<table><thead><tr>{columns}</tr></thead><tbody>{''.join(rendered)}</tbody></table></section>"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="从标准输入读取单份 V3.0 研究观察榜")
    for field in ("line", "variant", "as-of", "source-version"):
        parser.add_argument("--" + field, required=True)
    try:
        expected = vars(parser.parse_args())
        print(preview(sys.stdin.buffer.read(LIMIT + 1), **expected))
    except ValueError:
        parser.error("观察榜内容或来源不符合要求，未展示。")
