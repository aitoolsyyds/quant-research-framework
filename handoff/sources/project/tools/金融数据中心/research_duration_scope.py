"""Check every quarterly flow reference for cumulative amounts and shell-to-operating entity transitions."""
from research_notice_fields import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,bind,CF,SUB,csv,json,zipfile,Decimal,defaultdict)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'单季与累计分离'
REPORT=DEST/'期间与跨主体线索.json'
POLICY=dict(BASE,目标='从CORZQ季度累计错位反查全部有值观察的必要季度。保持试算、候选、比较列和修订版分别可查。',
 范围='全量有值观察，展开必要ARQ分支。没有必要季度引用者单列。全部实际季度原行进入风险扫描，不能把缺标签或无冲突解释为正确。',
 输入='原行、分支、主档候选和原始SEC Companyfacts及申报目录。GrossProfit美元、10-Q和10-K系列。身份另验。',
 判断规则='同一SEC档号、同截止日、同毛利标签同时有75至105天与150至381天金额，旧值等于累计且异于单季才触发。另查相同季度、较早营收成本毛利均零、实用版本收入为正毛利非零。二类风险独立。',
 业务边界='比较列可事后揭示错期，不代表旧时刻可用。相同金额不证明同口径，无直接标签时保留缺口。范围不因申报缺失缩小。禁止自动覆盖与按新证据筛股。',
 核验依据='保留两个位置、金额、起止、申报号、实际接收及主件。逐期标明早晚、直接使用与备选。按原件复核明显异常。',
 独立验收='按原观察数组和原始申报数据独立确认，依据同一原件分开季度列及累计列。对异常追踪同窗口中相邻季度，不作因子试算。',
 完成条件='每个观察和季度都有覆盖标记。无关疑点不影响无依赖范围。归因留待原件和主体证明。')
def branches(db):
    q=db.execute
    q("""create temp table b as with r as (select security_id,observation_date d,cutoff_utc cut,route,
          unnest(quarter_ordinals) idx from t where numerical_state='FINITE' and list_contains(required,'ARQ'))
       select r.*,m.cik,m.cik_size,f.ticker,f.fiscalperiod,f.reportperiod,f.date day0,f.currency,
         f.revenue,f.cor,f.gp,f.assets from r join m using(security_id)
         join f on f.ordinal=r.idx and f.security_id=r.security_id and f.dimension='ARQ'""")
    check(q("""select count(*),count(distinct(security_id,d,idx)),count(distinct(security_id,d)),count(distinct idx),
        count(distinct security_id),count(distinct cik),countif(currency!='USD') from b""").fetchall()==
        [(612780,612780,153195,116575,4701,4691,0)],'分母')
    q("""create temp table units as select distinct * exclude(d,cut,route) from b""")
    q("""create temp table shifts as select u.idx,p.ordinal prev_idx,p.date prior_day,p.assets prior_assets
       from units u join f p using(security_id,reportperiod)
       where p.dimension='ARQ' and p.date<u.day0 and p.revenue='0' and p.cor='0' and p.gp='0'
       and nullif(u.revenue,'')::decimal(38,8)>0 and nullif(u.gp,'')::decimal(38,8)<>0""")
    check(q('select count(*) from units').fetchall()==[(116575,)],'重复')
def collect(db,tmp):
    ends=defaultdict(set);missing=[]
    for cik,end in db.execute('select distinct cik,reportperiod from units').fetchall():ends[cik].add(end)
    p=tmp/'rows.csv'
    with p.open('w',newline='') as out,zipfile.ZipFile(CF) as z:
        write=csv.writer(out).writerow
        write('cik reportperiod start_day value0 acc form filed pos'.split())
        for i,cik in enumerate(sorted(ends)):
            name='CIK'+cik+'.json'
            if name not in z.NameToInfo:missing.append([cik,'NO_ARCHIVE_MEMBER']);continue
            raw=z.read(name)
            if b'"cik"' not in raw:
                missing.append([cik,'EMPTY_OBJECT' if raw.strip()==b'{}' else 'MEMBER_CIK_ABSENT'])
                continue
            if b'"GrossProfit"' not in raw:continue
            data=json.loads(raw,parse_float=Decimal)
            if not data.get('cik') or int(data['cik'])!=int(cik):
                missing.append([cik,'MEMBER_CIK_CONFLICT']);continue
            for j,r in enumerate(data['facts'].get('us-gaap',{}).get('GrossProfit',{}).get('units',{}).get('USD',[])):
                if r['end'] in ends[cik] and r.get('start') and r['form'] in ('10-Q','10-Q/A','10-K','10-K/A'):
                    write([cik,r['end'],r['start'],r['val'],r['accn'],r['form'],r['filed'],j])
            if i%500==0:print('SEC',i,flush=True)
    db.execute("""create temp table g as select *,reportperiod::date-start_day::date+1 days0
      from read_csv(?,all_varchar=true,header=true)""",[str(p)])
    p.unlink()
    return missing
def analyze(db,tmp):
    q=db.execute
    q("""create temp table pairs as select h.cik,h.reportperiod,h.acc,h.form,h.filed,h.pos qpos,l.pos longpos,
       h.start_day q_start,l.start_day long_start,h.value0 quarter_gp,l.value0 long_gp
       from g h join g l using(cik,reportperiod,acc,form,filed)
       where h.days0 between 75 and 105 and l.days0 between 150 and 381""")
    q("""create temp table matches as select u.idx,p.* from units u join pairs p using(cik,reportperiod)
        where nullif(u.gp,'')::decimal(38,8)=p.long_gp::decimal(38,8)
        and p.quarter_gp::decimal(38,8)<>p.long_gp::decimal(38,8)""")
    q("""create temp table coverage as with hits as (
       select u.idx,count(distinct p.acc) pair_count,
        count(distinct p.acc) filter (where p.quarter_gp::decimal(38,8)=nullif(u.gp,'')::decimal(38,8)) q_count
        from units u left join pairs p using(cik,reportperiod) group by 1)
        select u.*,h.pair_count,h.q_count,
         exists(select 1 from shifts s where u.idx=s.idx) transition_risk,
         exists(select 1 from matches m where u.idx=m.idx) duration_risk
        from units u join hits h using(idx)""")
    loc=tmp/'index.csv'
    with zipfile.ZipFile(SUB) as z,loc.open('w',newline='') as f:
        write=csv.writer(f).writerow
        write('cik acc form filed received doc member line'.split())
        for cik,accs in q('select cik,list(distinct acc) from matches group by 1 order by 1').fetchall():
            name='CIK'+cik+'.json'
            if name not in z.NameToInfo:continue
            data=json.loads(z.read(name))
            for nm in [name]+[x['name'] for x in data['filings']['files']]:
                a=data['filings']['recent'] if nm==name else json.loads(z.read(nm))
                for j,acc in enumerate(a['accessionNumber']):
                    if acc in accs:write([cik,acc,a['form'][j],a['filingDate'][j],a['acceptanceDateTime'][j],a['primaryDocument'][j],nm,j])
    q("""create temp table evidence as select m.*,s.received,s.doc,s.member,s.line from matches m
      left join read_csv(?,all_varchar=true,header=true) s using(cik,acc,form,filed)""",[str(loc)])
    loc.unlink()
    q("""create temp table impact as select b.security_id,b.d,b.cut,b.route,b.idx,c.transition_risk,c.duration_risk,c.pair_count,
        exists(select 1 from evidence e where e.idx=b.idx and e.filed<=b.d and try_cast(e.received as timestamptz)<=b.cut::timestamptz) observed_by_cut
        from b join coverage c using(idx)""")
    q("""create temp table panel as with j as (
       select security_id,d,count(*) refs,count(*) filter(where pair_count>0) comparable,
        bool_or(transition_risk) transition_risk,bool_or(duration_risk) duration_risk,bool_or(observed_by_cut) observed_by_cut
       from impact group by 1,2)
       select y.security_id,y.d,y.dependencies>0 prior_notice,t.route,coalesce(j.refs,0) refs,coalesce(comparable,0) comparable,
        coalesce(transition_risk,false) transition_risk,coalesce(duration_risk,false) duration_risk,coalesce(observed_by_cut,false) observed_by_cut,false eligible
       from y join t on y.security_id=t.security_id and y.d=t.observation_date left join j on j.security_id=y.security_id and j.d=y.d
       where y.numerical_state='FINITE'""")
    check(q("""select count(*),count(distinct(security_id,d)),countif(refs=4),countif(refs not in (0,4)),
        countif(transition_risk),countif(eligible) from panel""").fetchall()==[(210700,210700,153195,0,753,0)],'面板')
    check(q("""select count(*) from panel where security_id='SHARADAR:633408' and duration_risk and transition_risk""").fetchall()==[(7,)],'跨主体案例')
    stats={}
    for k,s in [('inputs','select transition_risk,duration_risk,count(*),count(distinct security_id),countif(pair_count>0),countif(q_count>0) from coverage group by all order by 1,2'),
     ('months','select route,transition_risk,duration_risk,count(*),countif(prior_notice),countif(observed_by_cut) from panel where refs>0 group by all order by 1,2,3'),
     ('evidence','select count(*),count(distinct acc),countif(received is null) from evidence')]:
        stats[k]=[list(r) for r in q(s).fetchall()]
    return stats
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=bind(db);branches(db)
        missing=collect(db,Path(tmp));stats=analyze(db,Path(tmp))
        files=persist(db,Path(tmp),[('原行覆盖','coverage','idx'),('前身候选','shifts','idx,prev_idx'),
         ('累计错位候选','evidence','idx,acc,qpos,longpos'),('逐项引用','impact','security_id,d,idx'),('观察','panel','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,missing=missing,
          policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),len(missing),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
