"""Independent decimal and issuer replay of daily and quarterly source leads."""
from collections import Counter,defaultdict
from decimal import Decimal
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import RULE,PLAN,WORK
from normalize import connect
from fiscal_numeric_audit import OUT as AUD
from fiscal_numeric import OUT as NUM
from research_gp_day import REPORT as DAY,DEST as LOC,PACK,VERSION,POLICY as BASE
from research_gp_packages import DEST as BATCH
from research_gp_guard import DATA as ORIGINAL
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
REPORT=OUT/'原件与分支独立复核.json'
POLICY=dict(BASE,目标='独立按原件号和金额重放关键关联，确认源件精度、缺口分类与引用覆盖。',
 判断规则='逐申报主键核对同一主体，不合并共同申报。按十进制原值、计量单位、季度数和来源定位复算字段对照。原包审计版本不同则不得复用。',
 输出='明细引用与证据复核总数、原件一致性及缺口分类。只记录输入对照，不授予发布资格。')
def pins():
    a=AUD/'独立复核.json';key=NUM/'金额原件.json';policy=AUD/'范围.json'
    check(sha(a)=='2a413014d40d0d069fdf51df1dbe1a5da4adb4ce9e92257b32debde5cbac1359'
      and sha(DAY)=='3ce23ad8693ebc39c49d592719188d5a5055e89330e78c61c8dd678da6845cce'
      and sha(PACK)==read(DAY)['source'][str(PACK)],'独立证据')
    audit=read(a);part=read(key)['parts']
    check(audit['source']==sha(key) and set(audit['parts'])==set(part) and audit['rule']==sha(policy),'原包审核')
    refs={str(f):sha(f) for f in (a,key,policy,DAY)}
    refs.update(read(PACK)['source']);refs.update(read(DAY)['source'])
    for k,v in read(DAY)['files'].items():refs[str(LOC/k)]=v
    for k,h in audit['parts'].items():
        p=AUD/(k[:-4]+'.json')
        doc=read(p)
        check(doc['diff']==0 and doc['part']==part[k] and doc['rule']==audit['rule'] and doc['archive']==k,'原件版本')
        refs[str(p)]=h
    check(all(sha(Path(k))==h for k,h in refs.items()),'上游变化')
    return refs
def replay(db):
    db.execute("set timezone='UTC'")
    for name,folder,k in [('cand',BATCH,'申报定位'),('b',BATCH,'输入与季包'),('r',BATCH,'金额定位'),
            ('g',LOC,'逐行分类'),('e',LOC,'全部线索'),('orig',ORIGINAL,'原报时间引用')]:
        db.read_parquet(str(folder/(k+'.parquet'))).create_view(name)
    q=lambda s:db.execute(s).fetchall()
    check(not q("""select idx from e where via is not null and
       ((via='DAY_CIK')!=same_cik or not same_day and idx!=679557) limit 1"""),'共同主体和登记日')
    grouped=defaultdict(list)
    for idx,acc,tag,period,duration,uom,value,raw,match in q('select idx,adsh,tag,ddate,qtrs,uom,value,input_value,equal_amount from r'):
        check(match==((Decimal(value)==Decimal(raw)) if raw and value else None),'精度')
        grouped[idx,acc,tag].append((period,duration,uom,value,raw))
    base={k:v for k,*v in q('select idx,cik,day,reportperiod,dimension,currency,assets,gp,candidates,asset_aligned,gp_aligned,risk,used_count from (select *,filed as day from b)')}
    originals=set(q('select idx,accession from orig where accession is not null'))
    alternate=set(q("select idx,accession from e where via is not null"))
    summary=Counter();seen=Counter()
    for idx,acc,via,package,issuer,day,period,nciks,asset,gross in q('select idx,adsh,via,package,issuer,sub_day,period,nciks,asset_check,gp_check from cand'):
        cik,fd,rp,dim,unit,av,gv,n,a,g,risk,uses=base[idx]
        seen[idx]+=1
        if via=='SEC_ID':
            originals.remove((idx,acc))
        else:
            alternate.remove((idx,acc))
            check((issuer==cik)==(via=='DAY_CIK') and day==fd.replace('-','') and risk=='NO_EXACT_LINK','备选来源')
        for tag,raw,quarters,want,aligned in [('Assets',av,'0',asset,a),('GrossProfit',gv,'1' if dim=='ARQ' else '4',gross,g)]:
            choices=grouped.pop((idx,acc,tag),[])
            check(all(d==period and qtr==quarters and x==raw for d,qtr,u,v,x in choices),'季度与输入')
            values=[v for d,qtr,u,v,x in choices if u==unit]
            if not package:found='NO_PACKAGE'
            elif not raw:found='NO_INPUT'
            elif not choices:found='NO_TAG'
            elif not values:found='CURRENCY'
            elif len(values)>1:found='MULTIPLE'
            elif not values[0]:found='EMPTY'
            else:found='EQUAL' if Decimal(raw)==Decimal(values[0]) else 'DIFFERENT'
            valid=(n==1 and found=='EQUAL' and via=='SEC_ID' and issuer==cik and nciks=='1'
                  and day==fd.replace('-','') and period==rp.replace('-',''))
            check(found==want and valid==aligned,'对照结果')
            if uses and valid:summary[tag]+=1
    check(not grouped and not originals and not alternate and all(seen[k]==v[7] for k,v in base.items()),'原始引用')
    check(not q("""select idx from b where risk='NO_EXACT_LINK' except all select idx from g"""),'漏行')
    items=defaultdict(list)
    for idx,cik,at,form,periodic,via,day,same_end in q('select idx,same_cik,received,form,periodic,via,same_day,same_end from e'):
        items[idx].append((cik,at,form,periodic=='1',via,day,same_end))
    late=[];counts=Counter()
    for idx,first,expected,uses in q("select idx,first_used,cause,used_count from g"):
        rows=items[idx];daily=[r for r in rows if r[0] and r[5]]
        same=[r for r in rows if r[4]=='DAY_CIK']
        others=any(r[4]=='DAY_ASSET_OTHER_CIK' for r in rows)
        periodic=[r for r in rows if r[0] and r[3] and r[6]]
        offer=any(r[2].startswith(('S-','F-','424B','POS AM')) for r in daily)
        news=any(r[2] in ('6-K','6-K/A','8-K','8-K/A') for r in daily)
        if others:group='BOTH_ISSUERS' if same else 'OTHER_ISSUER'
        elif any(not r[5] for r in same):group='FILING_DATE_CONFLICT'
        elif any(r[3] for r in same):group='PERIOD_REVIEW'
        elif same:group='OTHER_FORM'
        elif any(r[3] for r in daily):group='SAME_DAY_PERIODIC'
        elif offer:group='OFFER_AND_NEWS' if news else 'OFFER'
        elif news:group='NEWS'
        elif periodic:group='OTHER_DATE'
        else:group='UNCLASSIFIED_DAY' if daily else 'NO_LINK'
        check(group==expected,'归因')
        if uses:
            counts[group]+=1
            if periodic and all(r[1]>first for r in periodic):late.append(idx)
    check(sum(counts.values())==6370 and len(late)==8,'限制范围')
    return dict(source=len(base),packages=sum(seen.values()),amount_refs=q('select count(*) from r')[0][0],
        aligned=dict(summary),groups=dict(counts),late=sorted(late),used=sum(counts.values()))
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    refs=pins()
    with connect() as db:stats=replay(db)
    doc=dict(snapshot=V,manual=VERSION,plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,program=sha(SCRIPT),stats=stats,applied=0,eligible=False)
    print(REPORT,save_new(REPORT,doc),stats)
    check(read(REPORT)==doc,'复核读回')
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
