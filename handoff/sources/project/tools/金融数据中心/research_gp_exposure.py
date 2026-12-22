"""Cross-check the original financial statements. Overlay all GP input restrictions, including the 4Q bridge."""
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_packages import persist
from research_gp_context import REPORT as FIND,DEST as D,F,ROLES,VERSION,POLICY as BASE
from research_gp_issuer import REPORT as ISS,DEST as I
from research_gp_bridge import REPORT as BRIDGE,DEST as B
from research_gp_links import REPORT as LINK,DATA as L
from review_amounts import clean
from window_exceptions import RAW
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'观察口径与隔离'
REPORT=DEST/'分歧与实际引用.json'
POLICY=dict(BASE,目标='把原始列报与累计差额冲突传到所有实际引用位置。旧试算和原有比对记录保留。',
 范围='346942个原观察键，210700个已出值键，备选分支不混入。对照原始收入、成本及毛利差异、主体与版本、时间和零值。',
 判断规则='同一月末的每个依赖行都检查。直接毛利字段与输入不符单列，不自动撤销或确认旧值。按完整观察键区分直接金额、差额、冲突和无完整证据。所有未解口径、实际到达和许可继续限制。',
 输入='分支依赖、实际列报、毛利冲突、主体线索、第四季差额和原件。固定四个具有不同分歧机制的案例。',
 输出='全部原观察的位置与限制，命中差异的每个原行及原件日期，直接披露和差额分列。正式入口不修改。',
 独立验收='回查主档申报号、财年、日期、单位、同报表费用列示和季度重分类说明。逐项反向映射涉及的月末和复验范围。',
 完成条件='核对原行和实际影响，不允许差额证据覆盖直接冲突，时间、身份和资格单列。')
SAMPLES={
3057155:('1005284/000095017025100901/oled-20250630.htm','43a19a919a015aa3770fcfd0d45aa46828c22ad9eacfa67dd0a123cf377fd67c',
         '2025-06-30',1000,['(in thousands, except share and per share data) Three Months Ended June 30','Total revenue 171,794',
          'COST OF SALES 39,203','Gross margin 132,591','OPERATING EXPENSES:','Royalty and license expense 117']),
2473816:('923139/000155837025010727/ffic-20250630x10q.htm','53b909dcb7fe578b4ae4e07e06e3bdf9919fdf575db4595827cc4507fdb342f4',
         '2025-06-30',1000,['(In thousands, except per share data) Interest and divi','Net interest income (loss) 53,209',
          'Provision (benefit) for credit losses 4,194','Net interest income after provision (benefit) for credit losses 49,015',
          'Banking services fee income 1,948','Total non-interest income (loss) 10,277']),
1515311:('1752836/000175283620000060/cvet_20191231x10k.htm','2fec45a5c1eb239bcbf79fecf3323e59a9e3015400e92ad0eaa4086f3eb25db0',
         '2019-12-31',1000000,['(In millions, except per share amounts)','Summary of Quarterly Data (Unaudited)',
          'December 31, 2019 Net sales $ 941 $ 1,009 $ 1,018 $ 1,008 Gross profit (a) $ 177 $ 193 $ 191 $ 188',
          'reclassification of Vets First Choice shipping expenses that were previously included in Selling, general and administrative into Cost of sales']),
1594809:('1618921/000161892119000069/wba-2019831x10k.htm','e5e1cf16e260b80d85ed7f09ec69990e439391cb167e4126d90518d6e47af73a',
         '2019-08-31',1000000,['Summary of Quarterly Results (Unaudited) (in millions, except per share amounts)',
          'Fiscal 2019 Sales $ 33,793 $ 34,528 $ 34,591 $ 33,954 $ 136,866 Gross profit 7,641 7,754 7,453 7,228 30,076'])}
def setup(db):
    refs={}
    for name,folder,doc,h,filename in [
       ('s',D,FIND,'4418ff2828de42003078412031756c5c069af909538a5e811aa3cdd79c29d430','原行分组'),
       ('org',I,ISS,'bf145828bdb73c7590cfe767f829561d65fe154622aeb7b686f493c8cb2fd9aa','身份核查'),
       ('u',F,ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a','原行用途'),
       ('t',F,ROLES,sha(ROLES),'逐月字段'),
       ('bridge',B,BRIDGE,'aeba3f2d83e14dbe94731ef0571ad71f2f942bdde3ff6d3dbf0a3ce95476b17d','逐月补充证据'),
       ('pairs',B,BRIDGE,sha(BRIDGE),'年度与累计'),
       ('obs',L,LINK,'7def3fa3328677c25d0b41f1ee4d4c4c6d5c3c4e06feda4e4b86eee2cc086552','观察与限制')]:
        p=folder/(filename+'.parquet')
        check(sha(doc)==h and sha(p)==read(doc)['files'][p.name],'原输入')
        refs[str(doc)]=h;refs[str(p)]=sha(p)
        db.read_parquet(str(p)).create_view(name)
    return refs
def cases(db,refs):
    examples=[]
    for idx,(uri,h,period,scale,phrases) in SAMPLES.items():
        p=RAW/uri;side=Path(str(p)+'.json');source=read(side)
        check(sha(p)==source['sha256']==h and source['url']=='https://www.sec.gov/Archives/edgar/data/'+uri,'原件')
        refs[str(p)]=h;refs[str(side)]=sha(side)
        t=clean(p.read_bytes().decode('utf8','replace'))
        locs=[];offset=0
        for w in phrases:
            start=t.index(w,offset);locs.append([start,w]);offset=start+len(w)
        cik,acc,_=uri.split('/')
        vals=db.execute("""select ticker,revenue,cor,gp,statement_gp::bigint,post,named_cost from s where idx=?
                  and cik=? and replace(adsh,'-','')=? and reportperiod=? and currency='USD'""",[idx,cik.zfill(10),acc,period]).fetchall()
        check(len(vals)==1,'原件定位')
        ticker,r,c,g,f,post,roy=vals[0]
        if ticker=='OLED':
            check(roy and [r,c,g,f]==[v*scale for v in [171794,39203+117,132591-117,132591]],'许可费')
            reason='原列报将许可费放在毛利之后，历史成本多出的金额恰为该费用。不能认定供应商的实际算法。'
        elif ticker=='FFIC':
            check(post and r==g==(53209-4194+10277)*scale and c==0 and f is None and r!=1948*scale,'非息收入')
            reason='手续费收入是分项。同表拨备后净利息加非息收入等于输入收入。零成本和毛利经济含义未验证。'
        else:
            fy,ct,ytd,cy=db.execute("select fy_rev,fy_cost,ytd_rev,ytd_cost from pairs where idx=? and finding='PAIR_EQUAL'",[idx]).fetchall()[0]
            check(r==fy-ytd and c==ct-cy and g==r-c,'全年与九月')
            if ticker=='CVET':
                check(g==172*scale and f==188*scale and fy-ct==(177+193+191+188)*scale and r==1008*scale,'运输费')
                reason='年度补充季度表注明运费由销售管理费重分类至销售成本。年度减原九个月混入跨期差异。'
            else:
                check(ticker=='WBA' and r==33954*scale and g==7227*scale and f==7228*scale and fy-ct==30076*scale,'WBA')
                reason='年报直接季度毛利与差额不一致，保留单位精度及上期差异，不推定原因。'
        examples.append(dict(idx=idx,ticker=ticker,reportperiod=period,url=source['url'],scale=scale,anchors=locs,
           revenue=r,cost=c,gp=g,direct_gp=f,reason=reason))
    return examples
def compare(db):
    q=db.execute
    q("""create temp table actual as select u.security_id,u.d,u.route,u.idx,u.last_period,s.ticker,s.adsh,s.cik,
        s.reportperiod,s.fiscalperiod,s.package,s.revenue,s.cor,s.gp,s.statement_gp,s.gp_check,s.gross_conflict,
        s.sales_diff,s.cost_diff,s.named_cost,s.named_sales,s.zero_state,s.risk,i.category issuer_review,
        coalesce(s.gp_check='DIFFERENT',false) gp_difference
        from u join s using(security_id,idx) left join org i using(idx)""")
    q("""create temp table exposure as with roll as (
        select security_id,d,count(*) n,countif(gp_difference) gp_diff,countif(gross_conflict) gp_statement,
        countif(sales_diff or cost_diff) flow_gaps,countif(named_cost or named_sales) named,
        countif(issuer_review is not null) issuer_question,countif(zero_state='INTEREST_PRESENTATION') interest,
        countif(gp_difference and right(fiscalperiod,2)='Q4') q4_diff from actual group by 1,2)
        select o.security_id,o.d,o.phase,o.reason,o.cutoff,o.ids,o.route,o.disputed,o.missing_count,o.ambiguous,o.versions,
        o.revisions,o.joint,o.form_review,o.has_late,o.input_mask,o.venue_hold,r.* exclude(security_id,d),
        t.direct_match,b.extra,case when o.phase!='FINITE' then 'NOT_USED'
        when r.gp_diff>0 and b.extra then 'BRIDGE_CONFLICT'
        when r.gp_diff>0 then 'DIRECT_GP_DIFFERENCE'
        when r.flow_gaps>0 then 'FLOW_DIFFERENCE'
        when t.direct_match then 'DIRECT_AMOUNTS'
        when b.extra then 'BRIDGE_AMOUNTS'
        else 'MORE_EVIDENCE' end amount_state,false eligible
        from obs o left join roll r using(security_id,d) left join t using(security_id,d) left join bridge b using(security_id,d)
        where o.phase!='ALTERNATIVE'""")
    check(q("""select count(*),count(distinct (security_id,d)),countif(phase='FINITE'),sum(n),
          countif(phase='FINITE' and n!=len(ids)),countif(eligible),countif(gp_diff>0 and direct_match)
          from exposure""").fetchall()==[(346942,346942,210700,660964,0,0,0)],'全分母')
    stats=[list(x) for x in q("""select amount_state,count(*),countif(gp_statement>0),countif(gp_diff>0 and q4_diff=0),
      countif(issuer_question>0),countif(has_late>0),countif(input_mask is not null) from exposure group by 1 order by 1""").fetchall()]
    conflict=list(q("""select count(distinct idx),count(distinct a.security_id),count(distinct (a.security_id,a.d))
      from actual a join exposure e using(security_id,d) where gp_difference and amount_state='BRIDGE_CONFLICT'""").fetchall()[0])
    return stats,conflict
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        db.execute("set timezone='UTC'")
        refs=setup(db);examples=cases(db,refs)
        stats,conflict=compare(db)
        files=persist(db,Path(tmp),[('逐行作用','actual','security_id,d,idx'),('全观察限制','exposure','security_id,d')])
        doc=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,manual=VERSION,policy=POLICY,source=refs,files=files,
          columns=['amount_state','observations','statement_difference','non_q4_only','issuer','receipt_late','old_review'],
          stats=stats,bridge_conflict=conflict,examples=examples,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'复验')
        print(REPORT,sha(REPORT),stats,conflict)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
