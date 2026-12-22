"""Independently replay SEC legs and isolate differences due to comparatives in later filings."""
from collections import defaultdict,Counter
from decimal import Decimal
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from research_gp_packages import persist
from research_gp_windows import REPORT as WINDOWS,DEST as W,VERSION,inputs,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'同期数版本与独立验证'
REPORT=DEST/'逐键验收.json'
POLICY=dict(BASE,目标='不采用前序SQL金额，在原件里重取年度、本期、同期比较列及当年最初披露的同期金额，区分重列影响和其他差额。',
 判断规则='按原始合并标签和十进制值逐项重放。只有本期和原始同期可比，且各腿没有明细与毛利冲突，才拆分。原始同期差额与后报比较列差额相同，仅证明版本差额，未证明原因。多项差额互抵另列。',
 独立验收='全量按原始引用顺序和经济期间验证。单独核对SEC申报身份和截止时钟、累计与每季差额、重复键、缺项、金额精度及窗口覆盖。保留未通过或未能比较的观察。',
 输出='观察键、原始数值行、原先同期与后来比较数之差、窗口前后段差额、口径风险和无法分解的原因。只生成诊断记录。')
TAGS={'GrossProfit':'gp','Revenue':'rev','RevenueFromContractWithCustomerExcludingAssessedTax':'rev',
 'RevenueFromContractWithCustomerIncludingAssessedTax':'rev','Revenues':'rev','SalesRevenueNet':'rev',
 'CostOfGoodsAndServicesSold':'cost','CostOfGoodsSold':'cost','CostOfRevenue':'cost','CostOfSales':'cost'}
def load_data(db):
    refs=inputs(db)
    check(sha(WINDOWS)=='7e36351560045cb3fd7c0d66a0d0b6a7d46d58bad826a276db7ffd0e0e0e3f7e','前序证据')
    refs[str(WINDOWS)]=sha(WINDOWS)
    for n,k in [('r','历史窗口'),('candidate','参考行')]:
        p=W/(k+'.parquet');refs[str(p)]=read(WINDOWS)['files'][p.name]
        check(sha(p)==refs[str(p)],'原始映射')
        db.read_parquet(str(p)).create_view(n)
    q=db.execute
    check(q("""select count(*),count(distinct (security_id,d)),countif(w.ids!=r.ids or w.amount_state!=r.amount_state
             or w.route!=r.route or w.cutoff!=r.cutoff or w.phase!='FINITE') from r join w using(security_id,d)""").fetchone()
          ==(210700,210700,0),'原引用')
    q("""create temp table valid as select b.idx,b.cik,b.currency,l.package,l.adsh,l.period,e.received_from from l
         join b using(idx) join ev e on e.idx=b.idx and e.accession=l.adsh and e.form=l.form
         where l.issuer=b.cik and l.period=replace(b.reportperiod,'-','') and b.filed=e.filed and b.candidates=1
         and l.via='SEC_ID' and l.same_day and l.same_cik and l.same_end and l.nciks='1'
         and not e.clock_conflict and not e.multiple_versions and not e.amended and e.subjects=1
         and e.received_from is not null and b.cik!='' and b.currency!=''
         and l.fy||'-'||if(l.form='10-K' and b.dimension='ARQ','Q4',l.fp)=b.fiscalperiod
         and ((l.form='10-K' and l.fp='FY') or (l.form='10-Q' and l.fp in ('Q1','Q2','Q3')))
         qualify count(*) over(partition by b.idx)=1""")
    q("""create temp table legs as with ids as
       (select distinct annual_id idx,4 n from r where scope_status='LINKED'
        union select end_id,k from r where scope_status='LINKED' and k>0
        union select prior_id,k from r where scope_status='LINKED' and k>0)
       select distinct package,adsh,period ddate,n::varchar qtrs,currency from ids join valid using(idx)
       union select x.package,x.adsh,y.period,k::varchar,x.currency from r
        join valid x on r.end_id=x.idx join valid y on r.prior_id=y.idx where r.scope_status='LINKED' and r.k>0""")
    q("""create temp table facts as select a.*,f.tag,f.num_line,f.value,f.version,f.footnote from num f
       join legs a on f.adsh=a.adsh and f.uom=a.currency and f.qtrs=a.qtrs and f.ddate=a.ddate
       and split_part(f.filename,'/',-2)=a.package where f.tag in ? and f.version like 'us-gaap/%'
       and (segments is null or segments='') and (coreg is null or coreg='')""",[list(TAGS)])
    check(q("""select count(*) from (select package,num_line,tag,version,value from candidate
        except all select package,num_line,tag,version,value from facts)""").fetchone()==(0,),'前序数值遗漏')
    return refs
def check_amounts(db):
    q=lambda s:db.execute(s).fetchall()
    orig={};by_period=defaultdict(list)
    for i,sid,dim,fp,day,cik,ccy,rev,cost,gp,asset in q('select idx,security_id,dimension,fiscalperiod,reportperiod,cik,currency,revenue,cor,gp,asset_aligned from b'):
        y=int(fp[:4]);quarter=4 if dim=='ARY' else int(fp[-1])
        amt=int(gp) if dim=='ARY' and gp else int(rev)-int(cost) if rev and cost else None
        orig[i]=(sid,cik,ccy,dim,y*4+quarter,day,amt,asset)
        if dim=='ARQ':by_period[sid,y*4+quarter].append(i)
    filings={i:(adsh,period,received) for i,adsh,period,received in q('select idx,adsh,period,received_from from valid')}
    values=defaultdict(dict)
    for doc,day,n,ccy,tag,v,x in q('select adsh,ddate,qtrs,currency,tag,version,value from facts'):
        row=values[doc,day,int(n),ccy];c=TAGS[tag]
        row[c]=(Decimal(x),tag,v) if x and c not in row else None
    def one(key):
        row=values.get(key,{})
        out={};flow=None
        if row.get('gp'):out['gp']=row['gp']
        if row.get('rev') and row.get('cost'):
            a,b=row['rev'],row['cost']
            out['flow']=(a[0]-b[0],(a[1],b[1]),(a[2],b[2]))
        return out
    def collision(leg):
        return len(leg)==2 and leg['gp'][0]!=leg['flow'][0]
    def calc(kind,yr,now,prior):
        if kind not in yr:return
        if now is None:return yr[kind][0]
        if kind in now and kind in prior and now[kind][1:]==prior[kind][1:] and yr[kind][1]==now[kind][1]:
            return yr[kind][0]-prior[kind][0]+now[kind][0]
    out=[];cnt=Counter()
    rec=db.execute("""select security_id,d,ids,route,k,original,last_asset,scope_status,fy_doc,now_doc,prior_doc,cutoff,
              reported,derived,outcome,direct_delta,derived_delta,annual_id,end_id,prior_id from r""")
    while True:
        chunk=rec.fetchmany(6000)
        if not chunk:break
        for sid,d,ids,route,k,total,asset,status,fy,doc,old,cutoff,direct,by_flow,actual,dd,df,ann,end,prev in chunk:
            rows=[orig[i] for i in ids];last=rows[-1];cik,ccy=last[1:3]
            check(all(r[0]==sid and r[3]==route for r in rows) and asset==last[7] and end==ids[-1],'证券、分支或资产不一致')
            amounts=[r[6] for r in rows];used=sum(amounts)
            check(Decimal(total)==used and abs(used)<2**53 and k==last[4]%4,'金额或末期')
            linked=all(i in filings for i in ids)
            prior_ids=by_period[sid,last[4]-4] if k else []
            prior_ok=not k or (len(prior_ids)==1 and prior_ids[0] in filings and orig[prior_ids[0]][1:3]==(cik,ccy))
            if status!='LINKED':
                check((status=='NO_SINGLE_LINK' and not linked) or
                     (status=='NO_PRIOR_ANCHOR' and linked and not prior_ok),'待核条件漂移')
                check(actual=='NOT_LINKED' and all(v is None for v in (direct,by_flow,dd,df)),'未链接')
                out.append((sid,d,'REVIEW_LINK',None,None,None,None,None));continue
            check(linked and prior_ok and all(r[1:3]==(cik,ccy) and r[4]==last[4]-j for j,r in enumerate(rows[::-1]))
                  and all(filings[i][2]<cutoff for i in ids) and all(x[5]<y[5] for x,y in zip(rows,rows[1:])), '时点或主体')
            check(ann==ids[-k-1] and fy==filings[ann][0] and doc==filings[end][0],'年报与季报')
            annual=one((fy,filings[ann][1],4,ccy));current=prior=then=None
            if k:
                check(prev==prior_ids[0] and old==filings[prev][0] and
                    filings[prev][2]<filings[ann][2]<filings[end][2] and
                    filings[prev][1]<filings[ann][1]<filings[end][1],'比较期')
                current=one((doc,filings[end][1],k,ccy));prior=one((doc,filings[prev][1],k,ccy))
                then=one((old,filings[prev][1],k,ccy))
            x=calc('gp',annual,current,prior);y=calc('flow',annual,current,prior)
            check((direct,by_flow,dd,df)==(x,y,None if x is None else used-x,None if y is None else used-y),'原件复算差异')
            base=x if x is not None else y
            if any(collision(leg) for leg in [annual,current or {},prior or {}]):expect='BASIS_CONFLICT'
            elif base is None:expect='NO_AMOUNT'
            elif used!=base:expect='DIFFERENCE'
            elif y is None:expect='REPORTED_EQUAL'
            elif x is None:expect='DERIVED_EQUAL'
            else:expect='BOTH_EQUAL'
            check(actual==expect,'分类')
            kind='gp' if x is not None else 'flow'
            if expect in ('BASIS_CONFLICT','NO_AMOUNT'):reason=expect
            elif not k:reason='YEAR_ONLY'
            elif collision(then):reason='EARLIER_BASIS_CONFLICT'
            elif kind not in then or then[kind][1]!=prior[kind][1]:reason='NO_EARLIER_AMOUNT'
            else:
                earlier=then[kind][0]
                revision=prior[kind][0]-earlier
                first=sum(amounts[:-k])-(annual[kind][0]-earlier)
                second=sum(amounts[-k:])-current[kind][0]
                check(revision+first+second==used-base,'差额分解不平')
                if used==base:reason='OFFSET' if any((revision,first,second)) else 'NO_SHIFT'
                elif not first and not second:reason='COMPARATIVE_ONLY'
                elif revision:reason='COMBINED'
                elif first and second:reason='BOTH_SEGMENTS'
                elif first:reason='PRIOR_SEGMENT'
                else:reason='CURRENT_SEGMENT'
                out.append((sid,d,reason,kind,earlier,revision,first,second));cnt[reason]+=1
                continue
            out.append((sid,d,reason,None,None,None,None,None))
    check(len(out)==210700,'检查范围')
    db.execute("""create temp table matched(security_id varchar,d varchar,reason varchar,basis varchar,earlier decimal(35,4),
         shift decimal(35,4),prior_gap decimal(35,4),current_gap decimal(35,4))""")
    for off in range(0,len(out),5000):
        db.execute('insert into matched select '+','.join('unnest(?)' for _ in range(8)),[list(c) for c in zip(*out[off:off+5000])])
    return dict(cnt)
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=load_data(db);counts=check_amounts(db)
        db.execute("""create temp table inspected as select m.*,r.amount_state,r.outcome,r.k,r.route,r.cutoff,r.ids,
          r.annual_id,r.prior_id,r.end_id,r.prior_doc,r.fy_doc,r.now_doc,r.currency,r.last_asset,
          r.direct_delta,r.derived_delta,false eligible from r join matched m using(security_id,d)""")
        check(db.execute("""select count(*),count(distinct(security_id,d)),countif(eligible),countif(shift+prior_gap+current_gap
            !=coalesce(direct_delta,derived_delta)) from inspected""").fetchone()==(210700,210700,0,0),'复读金额')
        stats=[list(r) for r in db.execute("""select amount_state,outcome,reason,count(*),count(distinct ids),
             countif(last_asset) from inspected group by 1,2,3 order by 1,2,3""").fetchall()]
        files=persist(db,Path(tmp),[('版本影响','inspected','security_id,d'),('原件同期与比较明细','facts','package,num_line')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,files=files,
             columns=['amount_state','outcome','reason','observations','windows','asset_match'],summary=stats,parts=counts,
             applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'重复或恢复核对')
        print(REPORT,sha(REPORT),counts)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
