"""Reproduce candidate selection from original prices and the matched-key register, then inspect original XML."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from xml.etree import ElementTree as ET
import hashlib
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from form13_unit_cohort import OUT as COHORT,PROOF,BATCH,config,DAY,KEYS,REVIEW,HISTORY,POLICY as BASE
from form13_unit_replay import prices,COMMON,RAW,QUARTER
from form13_quarter_axes import base
from form13_direct import raw_path,OUT as EARLY
from form13_increment import OUT as LATE

SCRIPT=Path(__file__)
OUT=WORK/'持仓对照原件复核'/sha(SCRIPT)[:16]/COHORT.parent.name
RESULT=OUT/'原件独立复核.json'
POLICY=dict(BASE,输入='原始行情、申报 XML、可用版本、当季目录、固定证券主档及 D010、既有逐键映射。以 XML 内实际行序重建数量和金额。',
 独立验收='Python 十进制分别重放入组、逐行及汇总，双向比较每一键，每一行及申报分组。既有映射和证券主档属于共享依据。')
def test(px,qty,amount):
    v=px*qty
    return abs(v-amount)<=Decimal('0.5'),abs(v/1000-amount)<=Decimal('0.5'),int(v//1000)==amount,(-(-v/1000).to_integral_value(rounding='ROUND_FLOOR'))==amount
def xml(doc,newer):
    a=doc['id'];c=doc['cik']
    p=raw_path(dict(accession=a,cik=c))
    rec=(LATE if a in newer else EARLY)/'逐件'/(c+'-'+a+'.json')
    check(sha(rec)==doc['source'],'来源 '+a)
    raw=p.read_bytes()
    res=read(rec)['result']
    check(hashlib.sha256(raw).hexdigest()==res['raw'] and sha(p.with_suffix('.txt.json'))==res['metadata'],'原件 '+a)
    body=raw.split(b'<XML>')[2].split(b'</XML>')[0].strip()
    check(hashlib.sha256(body).hexdigest()==doc['attachment'] and b'<!ENTITY' not in body and b'<!DOCTYPE' not in body,'附件 '+a)
    counts=total=quantity=0
    for item in ET.fromstring(body):
        fields={n.tag.rsplit('}',1)[-1]:(n.text or '').strip() for n in item.iter() if not len(n)}
        qty=int(fields['sshPrnamt']);amount=int(fields['value'])
        counts+=1;total+=amount;quantity+=qty
        if fields['sshPrnamtType']=='SH' and not fields.get('putCall'):
            yield fields['cusip'],counts,qty,amount
    check((counts,total,quantity)==(doc['count'],doc['value'],res['facts']['actual_qty']),'申报总量 '+a)
def select(db,cfg,people):
    first,second,raw=prices()
    master=list(cfg['files']['tickers'])
    db.read_parquet(master,hive_partitioning=False).create_view('reference_master')
    db.read_parquet(list(base()['paths']['holdings']),hive_partitioning=False).create_view('holds')
    db.read_parquet(str(KEYS)).create_view('positions')
    q=db.execute
    common={r[0] for r in q("""select ticker from reference_master where "table"='stocks' and contains(category,'Common Stock')""").fetchall()}
    labels={line[:9] for line in (RAW/(QUARTER+'.txt')).read_text().splitlines() if
            line[67:70]!='*D*' and line[40:67].strip() in COMMON}
    cur=q("""select investorid,ticker,accession_number,cusip,method,cast(value as decimal(21,1)),
          cast(units as decimal(21,1)),cash_delta,unit_delta,n_lines,n_shared,classes
          from positions join holds using(investorid,ticker,securitytype) where date=? and securitytype='SHR'""",[DAY])
    keys=defaultdict(dict);n=0
    while rows:=cur.fetchmany(32768):
        n+=len(rows)
        for i,t,a,c,m,v,u,dv,du,lines,shared,classes in rows:
            if m!='DIRECT' or shared or classes!=1 or people[i]['risks'] or c not in labels or t not in common:continue
            if t not in first or t not in second or first[t]!=second[t][1]:continue
            qty=int(u*1000);cash=int(v*1000000)
            if min(qty+du,cash+dv)<=0:continue
            check(c not in keys[a] and a in people[i]['candidate'],'版本或冲突')
            keys[a][c]=(i,t,first[t],qty,cash,lines)
    check(n==1759614 and len(keys)==3923,'本季持仓及已选申报')
    print('入组回放',n,len(keys),raw,flush=True)
    return keys,raw
def run():
    guard(OUT,6<<30)
    check(test(Decimal('1500'),1,1)==(False,True,True,False) and
          test(Decimal('1500.0001'),1,1)==(False,False,True,False) and
          test(Decimal('1000'),1,1)==(False,True,True,True) and
          test(Decimal('999.9'),1,1)==(False,True,False,True) and
          test(Decimal('1.5'),1,1)==(True,False,False,True),'边界')
    cfg,b=config()
    receipt=read(PROOF)
    check(sha(PROOF)=='572d67c9bc73cd63abaa38913e4be39fe8b97b774e2527832e8e3ec2a8e175b8'
        and b==read(COHORT/'依据.json') and receipt['binding']==sha(COHORT/'依据.json')
        and all(sha(BATCH/f)==h for f,h in receipt['files'].items()),'批次')
    people={r['vendor']['id']:r for r in read(REVIEW/'管理人.json').values()}
    cik={c:r['vendor']['id'] for c,r in read(REVIEW/'管理人.json').items()}
    newer=read(REVIEW/'异动申报.json');docs=read(HISTORY);docs.update(newer)
    with connect() as db:
        keys,raw=select(db,cfg,people)
        def items(name):
            return db.execute('select * from read_parquet(?)',[str(BATCH/(name+'.parquet'))]).fetchall()
        lines={(a,j):(c,u,v,p,d,k,lo,hi) for a,c,j,u,v,p,d,k,lo,hi in items('perline')}
        pos={(a,c):(i,t,px,n,rq,rv,q,v,mode,tight,why,old,n2,amt,qty,d,k,lo,hi)
             for i,t,a,c,px,n,rq,rv,q,v,mode,tight,why,old,n2,amt,qty,d,k,lo,hi in items('checks')}
        filings={r[0]:r[1:] for r in items('filings')}
    check((len(lines),len(pos),len(filings))==(43836,41316,3923),'输出重复')
    counts=Counter();docstats=Counter();versions=Counter()
    for index,(a,scope) in enumerate(sorted(keys.items()),1):
        d=docs[a]
        group=defaultdict(list)
        for c,j,u,v in xml(d,newer):
            if c not in scope:continue
            px=scope[c][2]
            flags=test(px,u,v)
            check(lines.pop((a,j))==(c,u,v,px*u,*flags),'逐行 '+a)
            group[c].append((u,v,*flags))
        check(group.keys()==scope.keys(),'申报选组 '+a)
        counts['source_rows']+=d['count']
        stats=Counter()
        for c,(i,t,px,qty,cash,n) in scope.items():
            parts=group[c]
            rq,rv=(sum(x) for x in list(zip(*parts))[:2])
            usd,k,lo,hi=map(all,list(zip(*parts))[2:])
            du=abs(rq-qty);dv=abs(rv-cash)
            label='OUTSIDE' if du>50 or dv>50000 else 'BOUNDARY' if du==50 or dv==50000 else 'INSIDE'
            old=du<=50 and label=='OUTSIDE'
            agg=abs(px*rq-rv)*2<=n,abs(px*rq/1000-rv)*2<=n
            why={(True,True):'BOTH',(False,True):'THOUSANDS_ONLY',(True,False):'DOLLAR_ONLY',(False,False):'NEITHER'}[agg]
            check(pos.pop((a,c))==(i,t,px,n,rq,rv,qty,cash,label,du<=50,why,old,len(parts),rv,rq,usd,k,lo,hi),'整键 '+a+' '+t)
            check(d['cik'] in cik and cik[d['cik']]==i,'管理人')
            is_control=label!='OUTSIDE'
            stats.update(dict(old=old,control=is_control,kc=is_control and k and not usd,dc=is_control and usd and not k,
                       k=k and not usd,usd=usd and not k))
            counts.update(dict(positions=1,prior=old,prior_k=old and k,prior_lost=old and agg[1] and not k,
              lost_k=agg[1] and not k,lost_usd=agg[0] and not usd,controls=is_control,control_k=is_control and k,
              inside_k=label=='INSIDE' and k,boundary_k=label=='BOUNDARY' and k,lines=len(parts)))
        check(filings.pop(a)==(len(scope),stats['old'],stats['control'],stats['kc'],stats['dc'],stats['k'],stats['usd']),'申报聚合 '+a)
        versions[d['form']+' '+d['type']]+=1
        docstats.update(dict(filings=1,prior=stats['old']>0,without_control=stats['old']>0 and stats['control']==0,
               mixed=stats['usd']>0 and stats['k']>0,additional=not stats['old'] and stats['kc']>0,additional_keys=stats['kc'] if not stats['old'] else 0))
        if not index%1000:print(index,counts['positions'],counts['lines'],flush=True)
    check(not lines and not pos and not filings,'遗漏')
    OUT.mkdir(parents=True,exist_ok=True)
    stats=dict(counts=dict(counts),filings=dict(docstats),version_counts=dict(versions),raw=raw)
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,script=sha(SCRIPT),comparison=sha(PROOF),
                stats=stats,corrected=0,eligible=False)
    print(RESULT,save_new(RESULT,result),stats)
if __name__=='__main__':
    with external_output_lock(M/'持仓对照原件.lock'):run()
