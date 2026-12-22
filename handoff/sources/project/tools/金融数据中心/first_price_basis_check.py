"""Independently replay source CSVs, including negative lookups. No adjusted-price inference."""
import csv,io,zipfile
from collections import defaultdict,Counter
from pathlib import Path
from decimal import Decimal
from center import M,V,guard,check,sha,read,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import acquisition,save_new
from symbol_sources import archives
from first_price_basis import REPORT,SCRIPT as MAIN,POLICY as BASE,CACHE
from kibot_reference import inventory,BRANCH
SCRIPT=Path(__file__)
OUT=WORK/'首价原包逐行复核'/sha(SCRIPT)[:16]
PROOF=OUT/'原件复查.json'
POLICY=dict(BASE,独立验收='使用原始三个压缩包全流及独立报价原行。以原表永久编号匹配主档及首次价格日期。以十进制比较独立收盘，另查当日同码证券报价。')
def sources():
    data=acquisition()['tables']
    refs={t:archives(t)['snapshot'] for t in ('tickers','actions','stocks')}
    for t,r in refs.items():
        check(sha(Path(r['path']))==r['digest']==data[t]['sha256'],'原包'+t)
        r['rows']=data[t]['rows']
    return refs

def records(t,refs,wanted):
    ref=refs[t]
    with zipfile.ZipFile(ref['path']) as z, z.open(t+'.csv') as f:
        if t=='stocks':
            fields=f.readline().decode().strip().split(',')
            names={n.encode() for n in wanted}
            for i,b in enumerate(f,1):
                ticker=b.partition(b',')[0]
                if ticker not in names and not ticker.startswith(b'"'):continue
                values=next(csv.reader([b.decode()]))
                check(len(values)==len(fields),'列')
                if values[0] in wanted:yield i+1,dict(zip(fields,values))
        else:
            reader=csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''))
            for i,r in enumerate(reader,1):
                if r['ticker'] in wanted:yield i+1,r
    check(i==ref['rows'],'行数'+t)

def independent(rows):
    targets=defaultdict(set)
    for x in rows:
        for s in (x['ticker'],x['symbol']):targets[s].update([x['day'],x['first']])
    ledger=inventory()
    quotes=read(CACHE)['quotes']
    counts=Counter()
    for mode in ('raw','split','full'):
        for s,days in targets.items():
            item=quotes[mode].get(s)
            file=BRANCH/'raw/kibot'/mode/(s+'.csv')
            if not item:
                check(s not in ledger[mode] and not file.exists(),'报价缺档')
                continue
            check(sha(file)==item['digest']==ledger[mode][s]['sha256'] and str(file)==item['path'],'报价档案')
            seen=set()
            with file.open(newline='') as f:
                for n,(day,*vals) in enumerate(csv.reader(f),1):
                    d=day[6:]+'-'+day[:2]+'-'+day[3:5]
                    if d in days:
                        check(item['values'][d][:2]==[n,vals] and d not in seen,'独立行')
                        seen.add(d)
            check(seen==days.intersection(item['values']),'目标日期')
            counts[mode]+=len(seen)
    for x in rows:
        for s in {x['ticker'],x['symbol']}:
            for mode in ('raw','split','full'):
                y=quotes[mode].get(s)
                item=x['quotes'][s][mode]
                if not y:check(item is None,'档案')
                else:check(item['digest']==y['digest'] and all(item[k]==y['values'].get(x[k]) for k in ('day','first')),'逐日')
    return dict(counts)

def run():
    guard(OUT,3<<30)
    doc_sha=sha(REPORT)
    doc=read(REPORT)
    check(sha(REPORT)=='37a1fcefae86b647d5d4cf828e295949ccf9291eea90ca584d620d6c09e87bdb'
        and sha(PLAN)==doc['plan'] and sha(MAIN)==doc['program'] and doc['snapshot']==V
        and all(sha(Path(f))==h for f,h in doc['refs'].items()),'来源')
    rows=doc['rows']
    refs=sources()
    lines=independent(rows)
    want={x['ticker'] for x in rows}|{x['occupant']['ticker'] for x in rows if x['occupant']}
    master={}
    for i,r in records('tickers',refs,want):
        if r['table']=='stocks':
            check(r['ticker'] not in master,'主档重码')
            master[r['ticker']]=[i,r]
    events=defaultdict(list)
    for i,r in records('actions',refs,want):
        if r['action'] in ('split','adrratiosplit'):
            events[r['ticker']].append([r['date'],r['action'],r['value'],i])
    selected={(x['ticker'],x[k]) for x in rows for k in ('day','first')}|{(x['occupant']['ticker'],x['day']) for x in rows if x['occupant']}
    raw={}
    for i,r in records('stocks',refs,want):
        key=(r['ticker'],r['date'])
        if key in selected:
            check(key not in raw,'重复行情')
            raw[key]=[i,r]
    checks=[]
    for x in rows:
        t,d,e=x['ticker'],x['day'],x['first']
        line,r=master[t]
        check(int(r['permaticker'])==x['id'] and r['firstpricedate']==e and r['secfilings'].endswith('CIK='+x['cik']),'身份')
        ac=sorted(y for y in events[t] if y[0]>=d)
        check([y[:3] for y in ac]==x['actions'],'拆股')
        check((t,d) not in raw and raw[t,e][1]==x['next_price'],'次日行')
        owner=x['occupant']
        occupant=None
        if owner:
            s=owner['ticker']
            i,b=master[s]
            check(b['firstpricedate']<=d<=b['lastpricedate'] and 'SHARADAR:'+b['permaticker']==owner['id'] and
                b['secfilings'].endswith('CIK='+owner['cik']) and owner['same_issuer_id']==(b['secfilings']==r['secfilings'])
                and b['category'] in owner['classes'] and b['permaticker']!=r['permaticker'] and raw[s,d][1]==owner['price'],'同码原件')
            occupant=[i,raw[s,d][0]]
        for mode,field in [('raw','closeunadj'),('split','close')]:
            kb=(x['quotes'][x['symbol']][mode] or {}).get('first')
            label='NO_REFERENCE' if not kb else ('EXACT' if Decimal(kb[1][3])==Decimal(raw[t,e][1][field]) else 'DIFFERENT')
            check(label==x['next_'+mode],'价格口径')
        checks.append(dict(id=x['id'],master=line,price=raw[t,e][0],action_rows=[y[3] for y in ac],occupant=occupant))
    check(len(checks)==117 and len(raw)==155 and sha(REPORT)==doc_sha,'范围')
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,dict(program=sha(SCRIPT),source=doc_sha,plan=sha(PLAN),version=RULE,policy=POLICY,snapshot=V,
        quotes=lines,archives=refs,checks=checks,eligible=False,corrected=0)),len(raw),lines)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):
        run()
