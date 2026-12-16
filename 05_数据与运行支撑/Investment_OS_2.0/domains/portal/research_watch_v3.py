"""Read a single research snapshot. No service, persistence, ranking or execution.

The caller supplies the approved calendar cut, version and board independently.
The provider remains responsible for data provenance and score calculation.
"""
import argparse
import json
import math
import sys
from html import escape

from domains.control.contracts import _fields, _require, _text, _time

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

    seen, rendered = set(), []
    previous = None
    for rank, row in enumerate(rows, 1):
        _fields(row, ROW.split())
        sid, ticker, reason = (_text(row[k]) for k in ("security_id", "ticker", "reason"))
        score = _number(row["score"])
        _require(score <= 100 and type(row["rank"]) is int and row["rank"] == rank, "WATCH_RANK")
        key = (-score, sid)
        _require(sid not in seen and (previous is None or previous < key), "WATCH_ORDER")
        seen.add(sid)
        previous = key
        _fields(row["risk"], ("natr14",))
        risk = row["risk"]["natr14"]
        risk_text = "缺失" if risk is None else str(_number(risk))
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
