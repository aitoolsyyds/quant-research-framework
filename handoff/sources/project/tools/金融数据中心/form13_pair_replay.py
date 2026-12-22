"""Independently compare quarter candidate keys to raw XML using Python multisets."""
import hashlib
from collections import Counter,defaultdict
from pathlib import Path
from xml.etree import ElementTree as ET
from center import M,V,check,read,sha,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from form13_direct import DAY,raw_path
from form13_match import verify_master
from form13_version_check import rewind
from form13_version_pairs import OUT as PAIRS,POLICY as BASE,validate,REVIEW,HISTORY,CONTROL,DELTA
SCRIPT=Path(__file__)
OUT=WORK/'季度持仓配对复核'/sha(SCRIPT)[:16]/PAIRS.parent.name
SOURCE=PAIRS/'逐项/对照.json'
POLICY=dict(BASE,判断规则='直接从申报原始附件按申报号、CUSIP、数量口径和期权类别分组。独立逐家逆推版本，比较归并后双方明细数、金额数量与拒配。')
def classify(v,u):
    if abs(v)>50000 or abs(u)>50:return 'OUTSIDE'
    if abs(v)==50000 or abs(u)==50:return 'BOUNDARY'
    return 'INSIDE'
def run():
    guard(OUT,4<<30)
    check([classify(a,b) for a,b in [(50000,0),(-49999,49),(1,-51),(0,50),(-50001,0)]]==
           ['BOUNDARY','INSIDE','OUTSIDE','BOUNDARY','OUTSIDE'],'边界')
    people,_,_,stats=validate()
    keys=SOURCE.parent/'候选.parquet'
    r=read(SOURCE)
    check(r['binding']==sha(PAIRS/'范围.json') and read(PAIRS/'范围.json')['source']==sha(CONTROL)
        and r['file']==sha(keys) and not r['eligible'],'对照依据')
    records=read(HISTORY)
    records.update(read(REVIEW/'异动申报.json'))
    groups=defaultdict(list)
    for doc in records.values():groups[doc['cik']].append(doc)
    time_groups={records[a]['cik'] for a in stats['time_differences_seconds']}
    eligible={};ids={}
    for c,batch in groups.items():
        issues,hist=rewind(batch)
        if len(batch)==1 and not issues and c not in time_groups:continue
        selected=set() if issues or c in time_groups else set(hist[-1]['candidate'])
        check(selected==set(people[c]['candidate']),'版本差异')
        eligible[c]=selected
        ids[people[c]['vendor']['id']]=c
    check(len(ids)==len(eligible)==125,'目标组别')
    config=read(DELTA/'范围.json')
    with connect() as db:
        check(verify_master(db)==config['identity'],'证券映射')
        hint=dict(db.execute('select cusip,ticker from cusip_index where multiplicity=1 and check_digit_ok').fetchall())
        db.read_parquet(config['files'],hive_partitioning=False).create_view('vendor')
        db.read_parquet(str(keys),hive_partitioning=False).create_view('result')
        sql="""select investorid,ticker,securitytype,cast(value as decimal(28,6))*1000000,
              cast(units as decimal(28,6))*1000 from vendor where date=? and investorid in (select unnest(?))"""
        rows=db.execute(sql,[DAY,list(ids)]).fetchall()
        results=db.execute("""select investorid,ticker,securitytype,vendor_cash,vendor_units,cik,old_ref,
           new_ref,cusip,sec_cash,sec_units,change_type,numeric_test from result""").fetchall()
    check(Counter(rows)==Counter(z[:5] for z in results) and len(rows)==len(set(z[:3] for z in rows)),'供应商键')
    split={'PUT':'PUT','CLL':'CALL','DBT':'PRN','FND':'SH','PRF':'SH','WNT':'SH','SHR':'SH'}
    def vkey(i,t,s):return (ids[i],t,split.get(s,'UNCLASSIFIED'))
    vg=Counter(vkey(*z[:3]) for z in rows)
    by_key=defaultdict(dict)
    refs={}
    total=0
    for c in sorted(eligible):
        for doc in groups[c]:
            a=doc['id']
            f=raw_path(dict(cik=c,accession=a))
            raw=f.read_bytes()
            body=raw.split(b'<XML>')[2].split(b'</XML>')[0].strip()
            check(hashlib.sha256(body).hexdigest()==doc['attachment'] and b'<!ENTITY' not in body and b'<!DOCTYPE' not in body,'附件')
            refs[a]=dict(path=str(f),sha256=hashlib.sha256(raw).hexdigest(),body=doc['attachment'])
            count=value=0
            for entry in ET.fromstring(body):
                fields={n.tag.rsplit('}',1)[-1]:(n.text or '').strip() for n in entry.iter() if not len(n)}
                cusip=fields['cusip']
                qty=int(fields['sshPrnamt'])
                amount=int(fields['value'])
                u=fields['sshPrnamtType']
                side=fields.get('putCall','')
                kind={('','SH'):'SH',('','PRN'):'PRN',('Put','SH'):'PUT',('Call','SH'):'CALL'}.get((side,u),'REVIEW')
                count+=1;value+=amount
                if not hint.get(cusip):continue
                values=by_key[(c,hint[cusip],kind)].setdefault((a,cusip),[0,0])
                values[0]+=amount;values[1]+=qty
            check((count,value)==(doc['count'],doc['value']),'原件数量与金额')
            total+=count
    counts=Counter()
    for i,t,s,cash,units,c,old,new,code,money,qty,change,test in results:
        key=vkey(i,t,s)
        check(c==key[0],'CIK')
        links=by_key.get(key,{}) if vg[key]==1 else {}
        prior=next(iter(links))[0] if len(links)==1 else None
        surviving=[k for k in links if k[0] in eligible[c]]
        latest=surviving[0] if len(surviving)==1 else (None,None)
        values=links.get(latest,[None,None])
        check((prior,*latest,*values)==(old,new,code,money,qty),'配对对应')
        reason='BLOCKED' if not eligible[c] else {(True,False):'REMOVED',(False,True):'ADDED',
                  (True,True):'RETAINED',(False,False):'UNPAIRED'}[(bool(old),bool(new))]
        status=classify(cash-money,units-qty) if new else 'NO_PAIR'
        check(change==reason and test==status,'差额')
        counts[(reason,status)]+=1
    before=sum(x[6] is not None for x in results)
    after=sum(x[7] is not None for x in results)
    summary=dict(managers=len(eligible),filings=len(refs),xml_rows=total,keys=len(results),old=before,candidate=after,
       quarter=stats['keys'],old_pairs=stats['paired'],new_pairs=stats['paired']+after-before,
       table=[[a,b,n] for (a,b),n in sorted(counts.items())])
    check(all(summary[k]==v for k,v in r['stats'].items()) and summary['keys']==75023 and total==272109,'汇总')
    OUT.mkdir(parents=True,exist_ok=True)
    f=OUT/'配对核对.json'
    print(f,save_new(f,dict(plan=sha(PLAN),version=RULE,program=sha(SCRIPT),snapshot=V,policy=POLICY,
        source=sha(SOURCE),raw=refs,stats=summary,eligible=False)),summary)
if __name__=='__main__':
    with external_output_lock(M/'持仓配对复核.lock'):run()
