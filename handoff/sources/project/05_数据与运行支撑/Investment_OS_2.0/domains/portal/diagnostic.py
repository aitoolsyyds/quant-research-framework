"""Admin-only, frozen development-period diagnostics. Never recompute stock returns."""
import csv
import hashlib
import io
import json
import math

from domains.control.storage import guard

RUN = '4e52778143f50212'
GAPS = '62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b'
COMPARISON = 'd83aaa9dbd39b390bc5293579233684b86c9650df6f78cc763d51615468193c0'
METHODS = {'cm':'动量', 'cg':'毛利资产比', 'eq':'等权组合', 'up_r':'追涨', 'down_r':'反转'}


def bound(path, pin):
    if path.resolve(strict=True) != path or path.stat().st_size > 2_000_000:
        raise ValueError('Unexpected location or size')
    blob = path.read_bytes()
    if hashlib.sha256(blob).hexdigest() != pin:
        raise ValueError('Diagnostic receipt changed')
    return blob


def table(folder, receipt, name):
    return list(csv.DictReader(io.StringIO(bound(folder / name, receipt['files'][name]).decode('utf-8-sig'))))


def compare(gaps, reference):
    periods = [r for r in reference if r['segment']=='全段']
    if any(sorted(r['method'] for r in rows) != sorted(METHODS) for rows in (gaps, periods)):
        raise ValueError('Unexpected methods')
    records = []
    for key, name in METHODS.items():
        row = next(r for r in gaps if r['method']==key)
        ref = next(r for r in periods if r['method']==key)
        n = int(row['periods'])
        seats = 20*n
        known = seats - int(row['still_missing'])
        pairs = int(row['complete_periods'])
        pp = float(row['revised_price_pp'])
        if (n != (1508 if key in ('up_r','down_r') else 70) or n != int(ref['periods'])
                or not 0 <= pairs <= n or not 20*pairs <= known <= seats
                or not math.isfinite(pp) or not math.isclose(pp,float(ref['top20_diff_pp']),rel_tol=0,abs_tol=1e-9)):
            raise ValueError('Inconsistent development results')
        records.append(dict(name=name, periods=n, known=known, seats=seats, pairs=pairs, diff_pp=pp))
    return records


def summary():
    guard.require_external_output(guard.ROOT)
    root = guard.ROOT / '金融数据中心/00_执行管理/V4.0五榜收益' / RUN
    source = root / '缺口与日内拆解-51248820f36c'
    comparison = root / '排名与收益-bae9d22dd2e4'
    path = source / '复验.json'
    check = json.loads(bound(path, GAPS))
    review = json.loads(bound(comparison / '复验.json', COMPARISON))
    if (any(r['formal'] is not False or r['grade'] != 'C' for r in (check,review))
            or review['pins'].get(str(path)) != GAPS):
        raise ValueError('Different evidence scope')
    gaps = table(source, check, '五榜影响.csv')
    if gaps != check['summary']:
        raise ValueError('Unmatched gap report')
    return {'run': RUN, 'revision': COMPARISON[:12],
            'rows': compare(gaps, table(comparison, review, '固定榜与分组对照.csv'))}
