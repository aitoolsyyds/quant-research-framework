"""Read the Portal 07T research feed from a reviewed, immutable snapshot."""
import csv
import hashlib
import io
import json
import math
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[4] / "tools"))
from quant_results_volume import ROOT, require_external_output

TRIAL = ROOT / "因子历史库/研究与榜单/V3.2试排"
REVIEW = TRIAL / "交易所提示原件-dc29481416dd/席位核对-5ba857ce72b0"
RANKS = TRIAL / "五榜类别复核-b4daaf4bbe63"
PIN = "833377b7c86f442589cc98bb042f422d542f7c5952ef027ac0ac8c0ff449a7e3"
BOARDS = [
    ("momentum_12_1", "长线动量", "月末动量", "比较连续 12 个月末的复权收盘价，跳过最近一个月。"),
    ("gross_profit_assets", "长线毛利资产比（年报直核）", "毛利资产比", "只使用年报可直接核实的毛利与总资产，按两者比值排名。"),
    ("equal_weight", "长线等权", "等权组合", "只看两项都有数据的证券。动量和毛利资产比在交集内分别排名，各占一半。"),
    ("roc10_trend", "短线追涨", "追涨", "按最近 10 个交易日的涨跌幅从高到低排名。"),
    ("roc10_reversal", "短线反转", "反转", "涨跌幅越低，反向得分越高。高分只说明过去跌幅靠前。"),
]


def check(ok, message):
    if not ok:
        raise ValueError(message)


def verified(path, digest):
    check(path.resolve(strict=True) == path and path.stat().st_dev == ROOT.stat().st_dev, path)
    blob = path.read_bytes()
    check(hashlib.sha256(blob).hexdigest() == digest, f"快照校验失败 {path.name}")
    return blob


def number(value):
    if not value:
        return None
    n = float(value.removeprefix("'"))
    check(math.isfinite(n), value)
    return n


def snapshot():
    require_external_output(REVIEW, RANKS)
    review = json.loads(verified(REVIEW / "复核.json", PIN))
    check(review["grade"] == "C" and review["formal"] is False, "仅支持研究试排")
    links = {}

    def source(path):
        digest = review["files"][path.name] if path.parent == REVIEW else review["pins"][str(path)]
        blob = verified(path, digest)
        if path.suffix == ".csv":
            links[path.name] = {"sha": digest}
            return list(csv.DictReader(io.StringIO(blob.decode("utf-8-sig"))))

    for name in ("五榜与公告.html", "原件索引.csv", "短线观察日历.csv"):
        source(REVIEW / name)
    pool = {(r["信号日"], r["永久ID"]): r for r in source(REVIEW / "全池与名次.csv")}
    seats = {(r["榜单"], r["名次"]): r for r in source(REVIEW / "逐席核对.csv")}
    check(len(pool) == review["pool"] and len(seats) == review["seats"] == 100, "名册不完整")
    boards = []
    for slug, title, label, desc in BOARDS:
        path = RANKS / (slug + ".csv")
        rows = source(path)
        day = rows[0]["信号日"]
        cutoff = rows[0]["截止时间"]
        ids = {k for date, k in pool if date == day}
        check(len(rows) == len(ids) and {r["永久ID"] for r in rows} == ids, title)
        data = []
        ranked = 0
        for r in rows:
            sid, code = r["永久ID"], r["代码"]
            p = pool[day, sid]
            rank = int(r["名次"]) if r["名次"] else None
            score = number(r["百分位得分"])
            check(r["信号日"] == day and r["截止时间"] == cutoff and code == p["代码"], sid)
            check(p[title] == (r["名次"] or "未评分") and bool(rank) == (score is not None), sid)
            if rank:
                ranked += 1
                check(rank == ranked == len(data)+1 and 0 <= score <= 100, sid)
            seat = seats.get((title, r["名次"]), {})
            if rank and rank <= 20:
                check(seat["永久ID"] == sid and seat["代码"] == code and seat["信号日"] == day, sid)
                for key in ("百分位得分", "NATR14%", "风险核验", "风险观察日"):
                    check(seat[key] == r[key], (sid, key))
                check(seat["交易所状态"] == p["状态"], sid)
            data.append(dict(id=sid, code=code, name=r["证券名称"], rank=rank, score=score,
                move=number(r.get("ROC10%", r.get("动量%"))), gp=number(r.get("毛利资产比%")),
                a=number(r.get("第一项百分位")), b=number(r.get("第二项百分位")),
                reason=r["入榜依据或未评分原因"], vol=number(r["NATR14%"]),
                risk=r["风险核验"], riskDay=r["风险观察日"], status=p["状态"],
                event=seat.get("事项") or p["事项"], directory=p["目录时间"], change=p["目录至信号日变动"],
                filing=seat.get("申报编号"), received=seat.get("收件UTC"),
                category=r["类别复核"], evidence=r["类别依据"]))
        boards.append(dict(file=path.name, title=title, label=label, desc=desc, day=day,
                           cutoff=cutoff, note=rows[0]["状态"], ranked=ranked, rows=data))
    packet = dict(boards=boards, sources=links, pin=PIN)
    try:
        packet["postReview"] = comparison(boards)
    except (OSError, ValueError, LookupError, TypeError, RuntimeError, csv.Error):
        packet["postReview"] = None
    return packet



# These two tables are post-date diagnostics. Never merge them into boards or seats.
REVIEW_PIN = 'd67bac1f2bcceae56ab8713d41de26fb63d4614c1bbd626c771e1c4b16f6a99e'
REVISION = RANKS / '年报缺口-0c422fffbfe8/财年原件复排-9461753160b4'
CROSS = REVISION / '逐项验算-122514384afc'


def comparison(boards):
    require_external_output(CROSS)
    audit = json.loads(verified(CROSS / '复验.json', REVIEW_PIN))
    check(audit["grade"] == "C" and audit["formal"] is False and audit["returns_read"] is False,
          "不适用的复核范围")

    def table(path):
        pin = audit["files"][path.name] if path.parent == CROSS else audit["pins"][str(path)]
        return list(csv.DictReader(io.StringIO(verified(path, pin).decode('utf-8-sig'))))

    verified_top = table(CROSS / '前20复验.csv')
    top = {(v["榜单"], int(v["名次"])): v for v in verified_top}
    check(len(top) == len(verified_top) == 40, '不完整的名次复核')
    result = {}
    for board, name in zip(boards[1:3], ('毛利资产比', '同池等权'), strict=True):
        original = {r["id"]: r for r in board["rows"]}
        rows = table(REVISION / (name+'.csv'))
        check(len(rows) == len(board["rows"]) == len(original)
              and {v['永久ID'] for v in rows} == original.keys(), '两版证券池不一致')
        items, count = [], 0
        for row in rows:
            key = row['永久ID']
            prior = original[key]
            check(row['代码'] == prior['code'] and row['信号日'] == board['day']
                  and row['截止时间'] == board['cutoff'] and row['研究状态'] == 'C 级事后对照'
                  and row['原名次'] == str(prior['rank'] or ''), '原始证券或时点不符')
            rank = int(row['名次']) if row['名次'] else None
            score = number(row['得分'])
            check((rank is None) == (score is None), '缺少得分或名次')
            if rank is not None:
                count += 1
                check(rank == len(items)+1 == count and 0 <= score <= 100, '名次不连续')
                if rank <= 20:
                    proof = top[name,rank]
                    check(all(proof[k] == row[k] for k in ('永久ID','代码','原名次'))
                          and number(proof['复验分数']) == score, '前20复核不一致')
            items.append(dict(id=key, rank=rank, score=score, reason=row['说明'],
                              filing=row['申报编号'], risk=row['风险核验']))
        result[board['file']] = dict(rows=items, ranked=count, name=name,
                                    sha=audit['pins'][str(REVISION / (name+'.csv'))])
    check(sum(len(v['rows']) for v in result.values()) == audit['verified_rows'], '范围不完整')
    return dict(pin=REVIEW_PIN, tables=result)
