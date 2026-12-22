"""Offline audit of historical ticker candidates using the actual available daily reports."""
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
import hashlib
import json
from center import V, M, sha, check, read, guard, external_output_lock
from governance import WORK, RULE, PLAN
from first_price_tape import FIRST, OUT as TAPE, POLICY as BASE
from first_price_review import PLAN_ID
from first_price_aliases import REPORT as ALIASES
from first_price_joint import REPORT as JOINT
from event_tape import ROOT, URL, HEAD
from evidence import save_new

SCRIPT = Path(__file__)
OUT = WORK/'首日历史代码报送'/sha(SCRIPT)[:16]
POLICY = dict(BASE,
    输入='固定观察日、次日、旧版代码、新版代码、次日首个区间的候选代码、监管原件及当期已核对的独立行情。',
    判断规则='限定同日同场所，逐字匹配，分列有效正量、零量、未见代码、日期不支持和文件待取。次日对照不能证明前一天身份。',
    输出='逐证券列出两日各代码证据、原件行号和交叉验证线索，报告新旧码遗漏及代码易主风险。仅引用已有 19 项联合判定，不新授资格。',
    独立验收='按原文件字节拆行，复算原取件器全部命中与缺席项。另以关系查询独立核对候选代码和独立行情交集。',
    失败恢复='只读取已收齐的单日回执。输入集合按摘要冻结。缺件保留原状态，补件后另存一版。')

def scan(key, task, targets, digest):
    receipt = TAPE/'逐日'/(key+'.json')
    day = task['day'].replace('-', '')
    raw = ROOT/('CNMSshvol'+day+'.txt')
    metadata = raw.with_suffix('.json')
    entry = read(receipt)
    src = read(metadata)
    check(task['feed']=='CNMS' and key==task['day']+'CNMS' and sha(receipt)==digest
          and entry['key']==key and entry['binding']==PLAN_ID and entry['meta']['source']==src
          and entry['meta']['meta']==sha(metadata) and src['url']==URL+raw.name
          and src['path']==str(raw) and sha(raw)==src['sha256'], '原件 '+key)
    lines = raw.read_bytes().splitlines()
    check(lines[0].decode().split('|')==HEAD and int(lines[-1])==entry['meta']['lines']==len(lines)-2, '行数')
    found = dict.fromkeys(set(task['aliases']) | targets)
    seen = set()
    for i, line in enumerate(lines[1:-1], 2):
        date, code, qty, exempt, total, venue = line.decode('ascii').split('|')
        check(code and code not in seen and date==day and venue and venue!='O'
              and all(x.replace('.', '', 1).isdigit() for x in (qty,exempt,total)), '原行 '+key)
        seen.add(code)
        if code in found:
            found[code] = dict(line=i, raw=line.decode('ascii').split('|'), positive=Decimal(total)>0)
    check({t:found[t] for t in task['aliases']}==entry['hits'], '原代码反查 '+key)
    return {t:found[t] for t in sorted(targets)}

def state(day, symbol, evidence):
    if day<FIRST:
        return 'UNSUPPORTED'
    if day not in evidence:
        return 'PENDING'
    row = evidence[day][symbol]
    return 'NO_SYMBOL' if row is None else 'POSITIVE' if row['positive'] else 'ZERO'

def run():
    guard(OUT, 3<<30)
    cfg = read(TAPE/'计划.json')
    joint = read(JOINT)
    aliases = read(ALIASES)
    check(sha(TAPE/'计划.json')==PLAN_ID and cfg['plan']==sha(PLAN) and joint['plan']==sha(PLAN)
          and joint['source']==sha(ALIASES) and joint['version']==RULE and joint['snapshot']==V
          and sha(JOINT)=='dedfc43e0e25b6242ebaeac171aea9bdc762b680df9f96839ce8212109d9672e', '版本')
    data = aliases['data']
    base = {r[0]:r[1:5] for r in cfg['boundary']}
    check(len(base)==len(data)==len({r['id'] for r in data})==1672, '分母')
    wanted = defaultdict(set)
    for r in data:
        check(base[r['id']]==[r[k] for k in ('old','current','day','first')], '观察点')
        for column in ('day','first'):
            if r[column]>=FIRST:
                wanted[r[column]].update({r['symbol'], r['old'], r['current']})
    keys = [d+'CNMS' for d in sorted(wanted)]
    check(set(keys)<=set(cfg['tasks']), '监管日期')
    receipts = sorted((TAPE/'逐日').glob('*.json'))
    check(all(p.stem in cfg['tasks'] for p in receipts), '未登记日报')
    files = {p.stem:sha(p) for p in receipts}
    evidence = {k[:10]:scan(k,cfg['tasks'][k],wanted[k[:10]],files[k]) for k in keys if k in files}
    prior = {r['id']:r for r in joint['result']}
    counts = Counter()
    results = []
    for r in data:
        n,s = r['id'],r['symbol']
        item = dict(id=n,symbol=s,current=r['current'],old=r['old'],prior=r['prior_intervals'],
                    previous_class=prior[n]['classification'] if n in prior else None)
        for side in ('day','first'):
            d = r[side]
            status = {k:state(d,r[k],evidence) for k in ('symbol','current','old')}
            kb = r[side+'_evidence'][s]['kibot']['raw']
            item[side] = dict(date=d,states=status,kibot=kb)
            counts[side+'_'+status['symbol']] += 1
            if status['symbol']=='POSITIVE':
                counts[side+'_without_current'] += status['current']!='POSITIVE'
                counts[side+'_prior_occupant'] += bool(r['prior_intervals'])
                counts[side+'_with_kibot'] += kb=='POSITIVE'
            elif status['current']=='POSITIVE':
                counts[side+'_current_only'] += 1
        if n in prior:
            x = prior[n]
            check(x['date']==r['day'] and x['symbol']==s and item['day']['states']['symbol'] not in ('PENDING','UNSUPPORTED')
                  and (item['day']['states']['symbol']=='POSITIVE')==x['regulatory']['positive']
                  and (item['day']['kibot']=='POSITIVE')==x['independent'], '新增交易所对照')
        results.append(item)
    check(counts['day_UNSUPPORTED']==cfg['unsupported_observation']==481 and len(prior)==19, '范围')
    binding = dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,queue=PLAN_ID,
                   policy=POLICY,aliases=sha(ALIASES),joint=sha(JOINT),files=files)
    part = OUT/hashlib.sha256(json.dumps(files,sort_keys=True).encode()).hexdigest()[:16]
    part.mkdir(exist_ok=True, parents=True)
    key = save_new(part/'来源.json',binding)
    out = part/'历史代码.json'
    digest = save_new(out,dict(binding=key,records=results,evidence=evidence,counts=dict(counts),
        pending=[k for k in cfg['tasks'] if k not in files],eligible=False,corrected=0))
    print(out,digest,len(files),len(evidence),dict(counts),flush=True)

if __name__=='__main__':
    with external_output_lock(M/'首价代码历史.lock'):
        run()
