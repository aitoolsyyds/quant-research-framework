"""Replay September classifications on raw Sharadar rows, SEC 13F lines and official lists."""
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path
from xml.etree import ElementTree as ET

from center import M, guard, check, read, sha, external_output_lock
from evidence import save_new
from governance import WORK
from normalize import connect
from form13_axis_replay import inputs, rows
from form13_issuer_lines import HISTORY, original
from form13_nport import AN, KEY, DAY, REVIEW, KEYS, PROOF, RAW, FINAL, OUT as COMPARISON, setup
from nport_anchor_check import OUT as CHECKED

SCRIPT = Path(__file__)
OUT = WORK/'基金与机构持仓原件独立核验'/sha(SCRIPT)[:16]/COMPARISON.parent.name
RESULT = OUT/'原件逐键回读.json'
ALLOWED = {'ONE_REGISTRANT','MULTIPLE_REGISTRANTS'}
ACTIVE = {'LIVE','*A*'}

def directory(period,expected):
    records = {}
    lines = (RAW/(period+'.txt')).read_text(encoding='ascii').splitlines()
    check(len(lines)==expected,'清单总行数')
    for line in lines:
        check(len(line)==80,'定宽')
        code = line[:9]
        records[code] = ('REPEATED',None) if code in records else (line[67:70].strip() or 'LIVE',line[10:40].strip() or None)
    return records

def compare(old,new,hint,prior,current):
    a,name = current.get(old,(None,None))
    b,second = current.get(new,(None,None))
    c,first = prior.get(new,(None,None))
    if hint not in ALLOWED: result = 'NO_COMPARISON'
    elif old==new: result = 'SAME'
    elif b=='*D*':
        result = 'ADDED_REMOVED_NAME' if a=='*A*' and c in ACTIVE and name and name==first==second else 'DELETED'
    elif a=='*A*': result = 'ADDED'
    elif a in ACTIVE and b in ACTIVE: result = 'BOTH_LISTED'
    else: result = 'DIFFERENT'
    return a,b,c,result

def read_originals(selected):
    people = read(REVIEW/'管理人.json')
    new = read(REVIEW/'异动申报.json')
    docs = read(HISTORY)
    docs.update(new)
    seen = set()
    matched = defaultdict(list)
    total = 0
    for cik,p in people.items():
        i = p['vendor']['id']
        if i not in selected: continue
        for acc in p['candidate']:
            doc = docs[acc]
            check(acc not in seen and doc['cik']==cik,'管理人归属')
            seen.add(acc)
            tree = ET.fromstring(original(doc,new))
            check(len(tree)==doc['count'],'原件明细')
            total += len(tree)
            for item in tree:
                code = (item.findtext('{*}cusip') or '').strip()
                if code not in selected[i]: continue
                v = {node.tag.split('}')[-1]:(node.text or '').strip() for node in item.iter() if len(node)==0}
                if v['sshPrnamtType']=='SH' and not v.get('putCall'):
                    matched[i,code].append((acc,v,bool(p['risks'])))
    print('原件',len(seen),total,len(matched),flush=True)
    return matched,len(seen),total

def classification(lines,hint,flag,in_use,orig):
    evidence = (None,)*10
    reason = 'NO_LIVE_MATCH'
    if lines:
        forms = {a for a,_,_ in lines}
        items = [v for _,v,_ in lines]
        classes = len({v.get('titleOfClass','') for v in items})
        issuers = len({v['nameOfIssuer'] for v in items})
        figis = len({v['figi'] for v in items if v.get('figi')})
        shared = sum(bool(v.get('otherManager')) for v in items)
        risks = any(r for _,_,r in lines)
        cash = sum(int(v['value']) for v in items)-orig[0]
        units = sum(int(v['sshPrnamt']) for v in items)-orig[1]
        evidence = min(forms),len(forms),len(lines),classes,issuers,shared,figis,risks,cash,units
        if len(forms)>1: reason = 'MORE_THAN_ONE_FILING'
        elif in_use: reason = 'ALREADY_USED'
        elif max(classes,issuers,figis)>1: reason = 'MULTIPLE_CLASSES'
        elif shared or risks: reason = 'REPORTING_RISK'
        else: reason = 'CANDIDATE'
    if hint not in ALLOWED: reason = hint
    elif flag in ('*D*','REPEATED'): reason = 'STALE_LIST'
    amount = 'NOT_TESTED'
    if reason=='CANDIDATE':
        distance = max(abs(cash),abs(units)*1000)
        amount = 'OUTSIDE' if distance>50000 else 'BOUNDARY' if distance==50000 else 'INSIDE'
    return (*evidence,reason,amount)

def verify(db,cfg):
    prior,current = directory('2026q2',25333),directory(KEY,25789)
    indexed = {(t,k):(c,hint,m,o,r) for t,k,c,hint,m,o,r in db.execute(
        'select ticker,securitytype,cusip,hint,master,orphan,risk from read_parquet(?) where date=?',
        [str(AN/KEY/'review.parquet'),DAY]).fetchall()}
    check(len(indexed)==24260,'季度对照')
    targets = {}
    selected = defaultdict(set)
    for i,t,k in db.execute("select investorid,ticker,securitytype from read_parquet(?) where method='UNPAIRED'",[str(KEYS)]).fetchall():
        targets[i,t,k] = None
        c,h,*_ = indexed[t,k]
        if h in ALLOWED: selected[i].add(c)
    check(len(targets)==64549,'未匹配主键')
    controls,used = Counter(),set()
    for view,path in [('peer',FINAL/'peers.parquet'),('base_keys',KEYS)]:
        db.read_parquet(str(path)).create_view(view)
        check(db.execute('select count(*),count(distinct(investorid,ticker,securitytype)) from '+view).fetchall()[0]
              ==((2493381,)*2 if view=='peer' else (2557930,)*2),'季度唯一键')
    q = db.execute("""select p.*,k.method,k.cusip,k.accession_number from peer p join base_keys k
                      using(investorid,ticker,securitytype) where k.method<>'UNPAIRED'""")
    while block := q.fetchmany(32768):
        for x in block:
            i,t,k = x[:3]
            method,old,acc = x[-3:]
            new,h,m,_,_ = indexed[t,k]
            expected = compare(old,new,h,prior,current)
            check(x[3:-3]==(method,old,new,acc,m,h,*expected),'已有配对与跨期变动')
            controls[expected[-1]] += 1
            if k not in ('CLL','PUT','DBT') and old in selected.get(i,()):
                used.add((i,old))
    n = 0
    for t,i,k,d,v,u in rows('holdings',cfg):
        check(d==DAY,'报告期')
        n += 1
        if (i,t,k) in targets:
            check(targets[i,t,k] is None,'原件重复')
            targets[i,t,k] = Decimal(v)*1000000,Decimal(u)*1000
    check(n==2557930 and all(targets.values()) and n==len(targets)+sum(controls.values()),'原包分母')
    print('原包',n,controls,flush=True)
    matched,forms,total = read_originals(selected)
    reasons,amounts,kinds = Counter(),Counter(),defaultdict(list)
    seen = set()
    for row in db.read_parquet(str(FINAL/'unmatched.parquet')).fetchall():
        i,t,k = row[:3]
        c,h,m,o,r = indexed[t,k]
        flag = current.get(c,(None,))[0]
        before = prior.get(c,(None,))[0]
        evidence = classification(matched.get((i,c)),h,flag,(i,c) in used,targets.pop((i,t,k)))
        check(row[3:]==(c,o,h,m,r,flag,before,*evidence),'原件结果 '+str((i,t,k)))
        reason,amount = evidence[-2:]
        reasons[reason] += 1
        amounts[amount] += 1
        if reason=='CANDIDATE':
            check((i,c) not in seen,'重复使用')
            seen.add((i,c))
            kinds[k,o,h,amount].append(t)
    check(not targets,'未覆盖')
    result = dict(controls=dict(controls),reasons=dict(reasons),amounts=dict(amounts),
                  by_kind=[[*k,len(v),len(set(v))] for k,v in sorted(kinds.items())])
    check(result==read(PROOF)['stats'],'汇总')
    return dict(rows=n,forms=forms,lines=total,selected_managers=len(selected),stats=result)

def run():
    guard(OUT,5<<30)
    cfg,_ = setup()
    proof = read(PROOF)
    anchor = CHECKED/(KEY+'.json')
    check(sha(PROOF)=='f135e0e7b9af61075d58749e413c840a98c8355e685e0d209dfa9d7250839ed7'
          and proof['binding']==sha(COMPARISON/'规则.json') and cfg==read(COMPARISON/'规则.json')
          and all(sha(FINAL/k)==h for k,h in proof['files'].items()),'上游核验')
    check(sha(anchor)=='c832fb0a638f8a6f8324187760df473819d0059e43ce2e20ba2529765c0a43bc'
          and read(anchor)['reference']==cfg['references'],'证券标识核验')
    raw,hashes = inputs()
    with connect() as db:
        result = verify(db,raw)
    OUT.mkdir(parents=True,exist_ok=True)
    doc = dict(script=sha(SCRIPT),anchor=sha(anchor),source=sha(PROOF),packages=hashes,
               result=result,eligible=False,corrected=0)
    print(RESULT,save_new(RESULT,doc),result,flush=True)

if __name__=='__main__':
    with external_output_lock(M/'季度机构原件独立回查.lock'):
        run()
