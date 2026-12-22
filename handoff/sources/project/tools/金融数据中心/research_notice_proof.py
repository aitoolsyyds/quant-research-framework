"""Reconcile the field audit via Python sets, actual report amounts and filing times. No publication."""
from datetime import datetime
from collections import Counter
from research_notice_fields import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,bind,CF,SUB,csv,json,zipfile,Decimal,defaultdict,
 REPORT as FIELD,DEST as F)
from research_duration_scope import REPORT as PERIOD,DEST as P
from symbol_filings import RAW
import html,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'字段与累计交叉复验'
REPORT=DEST/'复核.json'
POLICY=dict(BASE,目标='独立检查空值、跨期和主体错配。逐观察回放所有原始分支和金额差异。四家重点公司核对原始展示列。',
 范围='全部有值观察与必要季度，通知复验的每个字段。重点原件仅适用于所列公司、期间与口径。数据更正仍须可用时间与版本授权。',
 输入='SEC原始提交目录、财报原件、Companyfacts累计和单季、冻结月末引用、实际引用和错位回执。',
 判断规则='逐键枚举季度及备选分支，以最大报告期定位资产。逐字段逐档号核对截止、差异和后发。缺证一律不算原值已匹配。按同档多列与另一文件拆分的季度数核对累计值。',
 输出='证券月、核查原因、证据及原件位置。比较和修复候选分开。修订不回填。旧空值汇总结果弃用。',
 业务边界='四家原件复核只覆盖明确列出的数据。主档CIK与会计主体不同，风险未闭合。未证明到达或更正不足时不放行。',
 独立验收='原行与按文件及位置重建的结果双向比较。错期以SEC财报的单季和累计两列及相邻季度复核。覆盖无证、过晚、直接、备选、身份改变。',
 完成条件='原行、金额时序、使用角色、范围和反例全部一致。保留未直接证明的字段。')
def read_inputs(db):
    pins=bind(db)
    baseline=pins.copy()
    for report,h in [(FIELD,'2e417472946e8460c06e7e9c21f7cdf1c1cd1678e5e8a54bd12d9466d5d0b9ae'),(PERIOD,'9cb8dfb8c7cd5494e253baecf94bb6b65ee3ebdd1f2e36d4d76d7c672e852542')]:
        check(sha(report)==h,'回执变更')
        doc=read(report)
        check(doc['source']==baseline and doc['manual']==VERSION and not doc['eligible'] and not doc['applied'],'上游')
        pins[str(report)]=h
        for k,v in doc['files'].items():
            p=report.parent/k
            check(sha(p)==v,'文件');pins[str(p)]=v
    for k,p in [('a',F/'实际字段.parquet'),('v',F/'申报值.parquet'),('s',F/'观察.parquet'),('panel',P/'观察.parquet'),
          ('details',P/'逐项引用.parquet'),('orig',P/'原行覆盖.parquet'),('candidate',P/'累计错位候选.parquet')]:
        db.read_parquet(str(p)).create_view(k)
    return pins
def verify(db):
    q=db.execute
    check(not q("""select a.idx from a join f on f.ordinal=a.idx where f.security_id<>a.security_id or f.dimension<>a.dim or f.date<>a.filed
      or f.reportperiod<>a.reportperiod or a.original is distinct from nullif(if(a.field='Assets',f.assets,f.gp),'') limit 1""").fetchall(),'原始金额')
    refs=defaultdict(list)
    for idx,k,value,day,form,recv,sd,sf in q('select idx,field,v,filed,form,received,sub_date,sub_form from v').fetchall():
        refs[idx,k].append((Decimal(value),day,form,datetime.fromisoformat(recv.replace('Z','+00:00')) if recv and day==sd and form==sf else None))
    by_month=defaultdict(dict)
    for row in q("""select security_id,d,cut,idx,field,direct,original,filed,total,original_hits,same_value,other_value,later_difference,
        amendment_difference,future_difference,unlinked from a""").fetchall():
        sid,d,cut,idx,k,direct,old,filed,*counts=row
        cut=datetime.fromisoformat(cut)
        expected=[0]*8
        for val,day,form,received in refs[idx,k]:
            expected[0]+=1
            if received is None:expected[7]+=1;continue
            visible=day<=d and received<=cut
            if visible and day==filed:expected[1]+=1
            if old is None:continue
            if day==filed and visible:expected[2+int(val!=Decimal(old))]+=1
            if day>filed and val!=Decimal(old):
                if visible:
                    expected[4]+=1
                    if form.endswith('/A'):expected[5]+=1
                else:expected[6]+=1
        check(expected==counts,'金额、缺证或时钟差异')
        by_month[sid,d][idx,k]=(direct,expected)
    check(len(by_month)==4334 and sum(map(len,by_month.values()))==21669,'字段范围')
    rows={(r[0],r[1]):r[2:] for r in q("""select security_id,d,revision,amendment,discrepancy,after_cut,fallback_revision,exact_sources,missing_link from s""").fetchall()}
    periods=dict(q('select distinct idx,reportperiod from a').fetchall())
    risk=set(q('select distinct security_id,d from r').fetchall())
    full={(sid,d):(count,flag,delta,early) for sid,d,count,flag,delta,early in q('select security_id,d,refs,transition_risk,duration_risk,observed_by_cut from panel').fetchall()}
    jumps=set(x[0] for x in q("""select distinct u.idx from orig u join f on u.security_id=f.security_id and u.reportperiod=f.reportperiod
       where f.date<u.day0 and f.dimension='ARQ' and f.revenue='0' and f.gp='0' and f.cor='0'
       and try_cast(u.revenue as decimal(38,8))>0 and try_cast(u.gp as decimal(38,8))!=0""").fetchall())
    accs=defaultdict(list)
    for idx,filed,recv in q('select idx,filed,received from candidate').fetchall():accs[idx].append((filed,recv))
    check(set(rows)==set(by_month)==risk,'风险清单')
    seen=0;refs_count=0
    for sid,d,cut,route,required,quarter,annual in q("""select security_id,observation_date,cutoff_utc,route,required,
        quarter_ordinals,annual_ordinals from t where numerical_state='FINITE'""").fetchall():
        seen+=1
        key=sid,d
        qs=quarter if 'ARQ' in required else []
        refs_count+=len(qs)
        early=any(day<=d and recv and datetime.fromisoformat(recv.replace('Z','+00:00'))<=datetime.fromisoformat(cut)
                  for idx in qs for day,recv in accs.get(idx,[]))
        check(full[key]==(len(qs),any(idx in jumps for idx in qs),any(idx in accs for idx in qs),early),'影响范围')
        if key not in risk:continue
        needed={}
        for dim in required:
            ids=annual if dim=='ARY' else quarter
            for idx in ids:needed[idx,'GrossProfit']=dim==route
            needed[max(ids,key=periods.get),'Assets']=dim==route
        vals=by_month[key]
        check(needed=={k:v[0] for k,v in vals.items()},'主用及备选')
        main=[x for direct,x in vals.values() if direct]
        flags=tuple(any(x[i] for x in main) for i in (4,5,3,6))+(any(not direct and x[4]>0 for direct,x in vals.values()),
           all(x[2]>0 and x[3]==0 for x in main),any(x[7]>0 for direct,x in vals.values()))
        check(rows[key]==flags,'缺证汇总')
    check(seen==len(full)==210700 and refs_count==612780,'季度范围')
    return [seen,refs_count,len(risk),len(jumps),len(accs)]

SNIPPETS={
'0001628280-20-002447':['In thousands','Total assets $ 6,273,148 ( 436,050 ) $ 5,837,098','285,175 360,962'],
'0001558370-24-009109':['in thousands','Gross profit 4,706 ( 617 ) ( 1,575 ) 2,514','Gross profit 2,176 735 479 3,390','Gross profit 2,669 742 ( 1,711 ) 1,700','Total assets $ 104,866 $ — $ 4,121 $ ( 129 ) $ 108,858'],
'0001558370-24-009107':['in thousands','Gross profit 963 335 ( 1,483 ) ( 185 )'],
'0001661920-18-000031':['In thousands','Total assets $ 642,258 $ 591,808'],
'0001564590-18-026502':['In thousands','591,808','quarterly periods within those years'],
'0001564590-18-026504':['In thousands','Total assets $ 609,664 $ 591,808','Total revenues 36,692 17,616 Expenses Lease operating and gas gathering 4,584 2,956 Production and ad valorem taxes 2,166 1,037'],
'0001213900-21-059558':['Total assets $ 347,742,624 $ 347,742,624','Total assets $ 347,606,096 $ 347,606,096','generate any operating revenues until after','temporary equity'],
'0001193125-22-088850':['generate any operating revenues until after','Legacy Core'],
'0001193125-22-031349':['Nine Months Ended September 30, Year Ended December 31, 2021 2020 2020 2019 (in thousands)','Gross profit 97,495 4,727 9,392 10,527','Total assets $ 2,106,553'],
'0001193125-22-141005':['Gross profit 238,862 9,392','Total Assets $ 2,438,864'],
'0001193125-22-218118':['Total Assets $ 2,704,048 $ 2,438,864','Gross Profit 238,862 9,392 70,003 14,533'],
'0001628280-22-014350':['Gross profit 70,003 14,533','operations prior to the reverse recapitalization are those of Core Scientific Holding Co.'],
'0001628280-22-023382':['Gross profit 12,717 24,538 82,720 39,071'],
'0001628280-22-030600':['Gross (loss) profit ( 27,076 ) 58,424 55,644 97,495','Total revenue 162,572 113,139 519,063 242,688','Total cost of revenue 189,648 54,715 463,419 145,193']}
def text_of(p):
    raw=re.sub(r'(?si)<(script|style|ix:header)\b.*?</\1>',' ',p.read_text(errors='replace'))
    return ' '.join(html.unescape(re.sub('<[^>]*>',' ',raw)).replace('\u200b',' ').split())
def documents(pins):
    evidence={}
    with zipfile.ZipFile(SUB) as z:
        for ci in ['874499','1009759','1661920','1839341']:
            m=json.loads(z.read('CIK'+ci.zfill(10)+'.json'))
            for a in [m['filings']['recent']]+[json.loads(z.read(row['name'])) for row in m['filings']['files']]:
                for i,acc in enumerate(a['accessionNumber']):
                    if acc not in SNIPPETS:continue
                    rel=ci+'/'+acc.replace('-','')+'/'+a['primaryDocument'][i]
                    p=RAW/rel;receipt=p.with_suffix('.htm.json');meta=read(receipt)
                    check(meta['sha256']==sha(p) and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and meta['bytes']==p.stat().st_size,'原件')
                    pins[str(p)]=meta['sha256'];pins[str(receipt)]=sha(receipt)
                    body=text_of(p)
                    pos=[body.find(t) for t in SNIPPETS[acc]]
                    check(min(pos)>=0,acc+str(pos))
                    evidence[acc]=dict(file=str(p),url=meta['url'],accepted=a['acceptanceDateTime'][i],
                       form=a['form'][i],filed=a['filingDate'][i],locators=pos)
    check(set(evidence)==set(SNIPPETS),'原件覆盖')
    return evidence
def examples(db):
    q=db.execute
    check(q("""select distinct idx,original from a where ticker='CGRNQ' and field='GrossProfit' order by 1""").fetchall()==
        [(156177,'4706000'),(346493,'963000'),(1574916,'2669000'),(3219659,'2176000')],'跨期毛利')
    check(q("""select count(*) from a where ticker='CGRNQ' and review_state='PERIOD_HOLD' and future_difference>0
        and later_difference=0 and d='2023-09-29'""").fetchall()==[(5,)],'迟报')
    check(q("""select d,original from a where ticker='GPORQ' and field='Assets' and review_state='PERIOD_HOLD'
        and amendment_difference>0 order by d""").fetchall()==[('2020-02-28','6273148000'),('2020-03-31','6273148000')],'分母影响')
    check(q("""select distinct idx,original from a where ticker='LONEQ' and field='Assets' and review_state='PERIOD_HOLD'
        and same_value=1 order by 1""").fetchall()==[(465561,'673263000'),(1353115,'642258000')],'资产角色')
    check(q("""select distinct f.revenue,f.cor,f.gp from f join a on f.ordinal=a.idx where a.idx=2857891""").fetchall()==
       [('36692000',str((4584+2166)*1000),str((36692-4584-2166)*1000))],'费用分离')
    check(q("""select idx,q_start,long_start,quarter_gp,long_gp,received from candidate where idx=372375""").fetchall()[0][:5]==
        (372375,'2021-07-01','2021-01-01',str((113139-54715)*1000),str((242688-145193)*1000)) and
        14533+24538+58424==97495 and 238862-97495==141367,'季度拆分')
    q("""create temp table flags as
       select p.security_id,p.d,p.prior_notice,p.route,p.observed_by_cut,p.transition_risk,p.duration_risk,
       coalesce(s.amendment,false) amendment_review,
       case when p.security_id='SHARADAR:633408' and duration_risk then 'MIXED_ENTITY_AND_DURATION'
         when a.ticker='CGRNQ' then 'LATE_RESTATEMENT'
         when a.ticker='GPORQ' and s.amendment then 'AMENDED_ASSET_INPUT'
         when a.ticker='GPORQ' then 'FLOW_BASIS_REVIEW'
         when a.ticker='LONEQ' then 'ANCHOR_MATCH_FLOW_REVIEW'
         when duration_risk then 'DURATION_REVIEW' when transition_risk then 'ENTITY_REVIEW'
         when s.amendment then 'AMENDMENT_REVIEW' when s.revision then 'COMPARATIVE_REVIEW'
         when s.discrepancy then 'SAME_DAY_REVIEW'
         else 'NOTICE_REVIEW' end review,false eligible
       from panel p left join s using(security_id,d)
        left join (select distinct security_id,d,ticker from a where review_state='PERIOD_HOLD') a using(security_id,d)
        where p.prior_notice or p.duration_risk or p.transition_risk""")
    check(q("""select count(*),count(distinct (security_id,d)),countif(prior_notice),countif(eligible),countif(review='MIXED_ENTITY_AND_DURATION'),
       countif(review='AMENDED_ASSET_INPUT') from flags""").fetchall()==[(4871,4871,4334,0,7,2)],'合并范围')
    return [list(x) for x in q('select review,count(*),countif(prior_notice),countif(observed_by_cut) from flags group by 1 order by 1').fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=read_inputs(db);docs=documents(pins)
        stats=verify(db);issues=examples(db)
        files=persist(db,Path(tmp),[('合并复验','flags','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,documents=docs,
           policy=POLICY,files=files,stats=stats,issues=issues,eligible=False,applied=0,
           invalidated=['8d1a8737d357e1ca/公告涉及的金额版本/按实际引用复验.json，缺证计数为空，汇总跳过，禁止引用。'],
           next_steps=['复核其余累计错位与实体跳变候选。确认实际时点前不允许替换历史。','LONEQ两期分母与原始标签金额相符，其他期间的成本还需分拆。','GPORQ后两个月的毛利口径另核。'])
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats,issues)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
