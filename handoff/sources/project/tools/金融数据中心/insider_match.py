"""Compare insiders to as-filed SEC extracts. No securities or timestamps are inferred."""
import csv
import os
import sys
import tempfile
from pathlib import Path

from center import M, V, check, external_output_lock, guard, read, sha
from evidence import acquisition, save_new
from governance import PLAN, QUEUE, RULE, WORK
from insider_index import INDEX, LAYOUT, binding, read_index
from insider_sources import ROOT, proof
from normalize import connect
from quote_check import checked_manifest

RULES = {
    '目标':'逐键核对内部人申报日期、表单、持有人、交易与异常线索。',
    '范围':'D009 全部历史键，含无交易持仓和修订，D002 同表标签下的全部映射。SEC 所有季度按实际申报日，不按文件名截取。',
    '业务边界':'CIK 只作发行人线索。持有人名称、申报日、证券类型和股数均不能单独证明证券连续性。',
    '输入':'冻结 D009、D002、原例外清单，SEC 季度申报、报告人、持仓和交易表。',
    '输出':'保留每个源键的线索个数、缺证状态、唯一候选的申报号、行号、价格、日期和脚注引用。',
    '判断规则':'发行人 CIK、申报日、修订表单、报告人全名规范化后匹配。再按交易或持仓、方向、代码、股数、余额、直接性双向唯一核对。交易日和价格不参与匹配。',
    '核验依据':'SEC Form 3/4/5 索引和原始季度包。后续原申报 XML 属同一披露源。分开记录原始日期和可用时点。',
    '容差':'仅删除姓名中标点和空格并统一大写。十进制定点精确比对，不自动转换单位、四舍五入、配平、改价或跨修订匹配。',
    '异常分类':'同键多候选或缺身份及未覆盖为 D。单一候选冲突按 E 线索待查。表面一致仍需可用时间、证券类别和独立复核。',
    '修复方法':'逐申报号回查原件、脚注、品种、变动和单位。确证后新增更正层并独立复验。',
    '修复边界':'保留原始包、原始字段、冲突和歧义。任何匹配均不等于正式可用，禁止自动选择首条。',
    '关联影响':'Q03、Q14、Q17、Q22。无交易与缺失交易分开。禁止由日级日期推定披露时刻或供应商到达时间。',
    '独立验收':'逐年源键双向差集及重键检查，例外绑定原始 ZIP 独立解析，再按季度原始 TSV 复查。',
    '失败恢复':'绑定变更另建结果，按年原子提交。部分季度试验与全部季度隔离，不用于推进正式状态。',
    '完成条件':'所有来源键恰一条对账，原例外全部可回查。完整覆盖仅表明执行比较，不授予任何数据资格。',
    '持续维护':'新季度、晚报、修订、映射或字段变化时重查涉及年份和历史影响。'}

PROGRAM = Path(__file__)
BASE = WORK/'内部人申报比对'/sha(PROGRAM)[:16]
PRIOR = 'c27c729dd0052ea108512ad42fc4f21d8299a69f89fd4f5358c95b92f7cbeac2'
PK = 'ticker,date,formtype,ownername,rownum'
ANCHOR = 'issuer,day,form,person'
JOIN = ANCHOR+',kind,code,qty,balance,directness'

def setup(db):
    db.execute(r"""
       create macro person_key(x) as regexp_replace(upper(x),'[\p{P}\s]+','','g');
       create macro num(x) as case when regexp_full_match(x,'[+-]?[0-9]{1,22}(\.[0-9]{1,16})?')
                         then try_cast(x as decimal(38,16)) end;
       create macro asof_day(x) as strftime(try_strptime(x,'%d-%b-%Y'),'%Y-%m-%d');
       create macro form_name(x) as case
          when x in ('3','4','5') then x
          when x in ('3/A','4/A','5/A') then 'RESTATED - '||left(x,1) end;
       create macro balance_key(x) as if(x='','',cast(num(x) as varchar));
    """)
    tests = [
        "person_key(' Jo-Anne R. ')='JOANNER' and person_key('肖')<>''",
        "form_name('4/A')='RESTATED - 4' and form_name('4')<>form_name('4/A')",
        "form_name('4X') is null and asof_day('29-FEB-2019') is null",
        "num('0.01')=num('0.0100') and num('0.01')<>num('-0.01')",
        "num('0.00000000000000001') is null and num('') is null",
        "balance_key('')<>balance_key('0') and balance_key('abc') is null",
        "asof_day('31-DEC-2024')='2024-12-31'"]
    for sql in tests:
        check(db.sql('select '+sql).fetchall()==[(True,)],sql)
    return len(tests)

def context(trial):
    cfg=binding()
    policy=sha(INDEX/'规则与范围.json')
    check(cfg==read(INDEX/'规则与范围.json'),'SEC policy')
    inputs=acquisition()['tables']
    files={t:checked_manifest(t,inputs) for t in ('insiders','tickers')}
    p,=[p for p in (WORK/'内部人日期').glob('*/日期适用性复核.json') if sha(p)==PRIOR]
    prev=read(p)
    check(sha(Path(prev['detail']))==prev['detailed_sha256'] and prev['plan']==sha(PLAN)
          and prev['totals']['rows']==inputs['insiders']['rows'],'previous input')
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue drift')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['dataset']=='insiders' and r['parent'] in ('Q03','Q14','Q22')]
    for qid in ('Q03','Q14','Q22'):
        group=[j for j in jobs if j['parent']==qid]
        check(len(group)==len(files['insiders']) and
              {j['input']:j['expected_sha256'] for j in group}==files['insiders'],'job scope '+qid)
    reports={}
    for q,url in cfg['quarters'].items():
        if trial and not (INDEX/q).exists():
            continue
        meta=proof(ROOT/(q+'.zip'),url)
        reports[q]=read_index(q,policy,meta['sha256'])['tables']
        check(reports[q]['SUBMISSION']['unknown']==0,'SEC unknown filing date '+q)
    digests={q:sha(INDEX/q/'manifest.json') for q in reports}
    if not trial:
        check(read(INDEX/'索引对账.json')['quarters']==digests,'incomplete index')
    scope=dict(program=sha(PROGRAM),version=RULE,snapshot=V,plan=sha(PLAN),rule=RULES,prior=str(p),
               prior_sha=PRIOR,files=files,index=str(INDEX),sec_policy=policy,quarters=digests,
               tasks={j['id']:j['input'] for j in jobs},trial=trial)
    return scope,prev,reports

def sec_year(db, yr, quarters):
    for name in LAYOUT:
        db.read_parquet([str(INDEX/q/(name+'.parquet')) for q in quarters],filename=True).create_view(name)
    db.execute(f"""create temp table filings as
        select regexp_extract(s.filename,'/([0-9]{{4}}q[1-4])/[^/]+$',1) as q,
            s.ACCESSION_NUMBER acc, s.ISSUERCIK issuer, asof_day(s.filing_date) as day,
            form_name(s.document_type) as form,person_key(r.rptownername) person,
            s.issuertradingsymbol symbol,r.rptownercik reporter, r.rptownername sec_owner
        from submission s join reportingowner r on s.accession_number=r.accession_number
         and regexp_extract(s.filename,'/([0-9]{{4}}q[1-4])/[^/]+$',1)=regexp_extract(r.filename,'/([0-9]{{4}}q[1-4])/[^/]+$',1)
        where right(s.filing_date,4)='{yr}' and regexp_full_match(s.issuercik,'[0-9]{{10}}')
          and s.issuercik<>'0000000000' and person_key(r.rptownername)<>''""")
    check(db.sql("select count(*) from filings where q='' or day is null").fetchall()==[(0,)],'quarter path')
    pieces=[]
    for name in LAYOUT:
        if name in ('SUBMISSION','REPORTINGOWNER'):
            continue
        trans=name.endswith('_TRANS')
        cols=("TRANS_ACQUIRED_DISP_CD, TRANS_CODE, num(TRANS_SHARES), TRANS_PRICEPERSHARE,"
              " TRANS_DATE, TRANS_PRICEPERSHARE_FN, TRANS_DATE_FN, TRANS_SHARES_FN" if trans
              else "'','',num('0'),'','','','',''")
        pieces.append(f"""select regexp_extract(filename,'/([0-9]{{4}}q[1-4])/[^/]+$',1),
             accession_number,'{name}',{name}_SK,'{name[0]}',SECURITY_TITLE,SHRS_OWND_FOLWNG_TRANS,
             DIRECT_INDIRECT_OWNERSHIP,{cols} from {name}""")
    db.execute("""create temp view facts(q,acc,branch,sk,cat,sec_title,remaining,directness,
        ad,code,qty,sec_price,sec_date,price_note,date_note,shares_note) as """+' union all '.join(pieces))
    db.execute(f"""create temp table candidates as
        select {JOIN},count(*) hits,case when count(*)=1 then first(struct_pack(
          q:=q,acc:=acc,branch:=branch,sk:=sk,reporter:=reporter,symbol:=symbol,
          sec_owner:=sec_owner,sec_title:=sec_title,sec_price:=sec_price,sec_date:=sec_date,
          price_note:=price_note,date_note:=date_note,shares_note:=shares_note)) end ref
        from (select *,cat||ad kind,balance_key(remaining) balance
              from filings join facts using(q,acc)
              where (ends_with(branch,'HOLDING') or ad in ('A','D')) and qty>=0)
        group by {JOIN}""")

def vendor_year(db,source,tickers):
    db.read_parquet(source,hive_partitioning=False).create_view('vendor')
    db.read_parquet(tickers,hive_partitioning=False).create_view('ticker_source')
    db.execute("""create temp table mapping as select ticker,permaticker,
        regexp_extract(secfilings,'[?&]CIK=([0-9]{10})$',1) issuer
        from ticker_source where "table"='insiders'""")
    check(db.sql('select count(*)-count(distinct ticker) from mapping').fetchall()==[(0,)],'issuer duplication')
    db.execute(f"""create temp table prepared as select *, count(*) over(partition by {JOIN}) vendor_hits from (
      select {PK},permaticker,issuer,date as day,formtype as form,person_key(ownername) person,
             securityadcode kind,transactioncode code,abs(num(transactionshares)) qty,
             balance_key(sharesownedfollowingtransaction) balance,directorindirect directness,
             transactiondate,transactionpricepershare,transactionshares,securitytitle,transactionvalue
      from vendor left join mapping using(ticker))""")

def match(db):
    db.execute(f"""create temp table linked as
        with pairs as (
        select *, if(hits=1 and vendor_hits=1,ref,null) sec
        from prepared left join (select {ANCHOR},count(*) anchors from filings group by {ANCHOR})
             using({ANCHOR}) left join candidates using({JOIN}))
        select {PK},permaticker,issuer,coalesce(anchors,0) anchors,coalesce(hits,0) hits,vendor_hits,
          case when issuer is null or issuer in ('','0000000000') then 'NO_ISSUER'
               when person='' then 'NO_OWNER'
               when pairs.anchors is null then 'NO_FILING_LINK'
               when pairs.hits is null then 'NO_TRANSACTION_LINK'
               when hits<>1 or vendor_hits<>1 then 'AMBIGUOUS'
               else 'CANDIDATE' end as linkage,
          sec,
          case when sec is null then 'UNKNOWN'
            when kind in ('D','N') then if(transactiondate='','HOLDING','CONFLICT')
            when transactiondate='' or asof_day(sec.sec_date) is null then 'MISSING'
            when transactiondate=asof_day(sec.sec_date) then 'EXACT' else 'DIFFERENT' end date_check,
          case when sec is null then 'UNKNOWN'
            when transactionpricepershare='' and sec.sec_price='' then 'BOTH_BLANK'
            when num(transactionpricepershare) is null or num(sec.sec_price) is null then 'MISSING_OR_FORMAT'
            when num(transactionpricepershare)=num(sec.sec_price) then 'EXACT'
            else 'DIFFERENT' end price_check,
          case when sec is null then null else ownername=sec.sec_owner end raw_name_equal,
          case when sec is null then null else ticker=sec.symbol end raw_ticker_equal
        from pairs""")

def summarize(db, folder, expected, exceptions):
    db.read_parquet(str(folder/'links.parquet')).create_view('result')
    counts = db.sql(f'select count(*),count(distinct ({PK})),countif((linkage=\'CANDIDATE\')<>(sec is not null)) from result').fetchall()[0]
    check(counts==(expected,expected,0),'output count or ambiguity')
    for a,b in [('vendor','result'),('result','vendor')]:
        check(db.sql(f'select count(*) from {a} anti join {b} using({PK})').fetchall()==[(0,)],'key loss')
    totals={}
    for col in ('linkage','date_check','price_check'):
        totals[col]=dict(db.sql(f'select {col},count(*) from result group by 1').fetchall())
    db.execute(f'create temp table flags as select {PK},cast(null as varchar) as reason from result limit 0')
    if exceptions:
        db.executemany('insert into flags values(?,?,?,?,?,?)',exceptions)
    rows=db.sql(f"""select {PK},reason,issuer,linkage,sec,price_check,date_check,transactiondate,
        transactionpricepershare,transactionvalue,securityadcode,transactioncode,transactionshares,
        sharesownedfollowingtransaction,directorindirect,securitytitle from result join flags using({PK})
        join vendor using({PK}) order by {PK}""")
    keys=rows.columns
    cases=[dict(zip(keys,r,strict=True)) for r in rows.fetchall()]
    check(len(cases)==len(exceptions),'missing cases')
    details=save_new(folder/'异常.json',dict(cases=cases))
    return dict(rows=expected,totals=totals,exceptions=len(cases),details=details,links=sha(folder/'links.parquet'))

def run(years):
    guard(BASE,8<<30)
    cfg,prev,reports=context(bool(years))
    root=BASE
    if years:
        import hashlib
        root=BASE/'试验'/hashlib.sha256(str((sorted(cfg['quarters'].items()),sorted(years))).encode()).hexdigest()[:16]
    root.mkdir(parents=True,exist_ok=True)
    binding_sha=save_new(root/'规则与范围.json',cfg)
    exceptions=read(Path(prev['detail']))['exceptions']
    items={}
    for source in sorted(cfg['files']['insiders'],reverse=True):
        yr=Path(source).parent.name[5:]
        if years and yr not in years:
            continue
        quarters=sorted(q for q,t in reports.items() if t['SUBMISSION']['first'][:4]<=yr<=t['SUBMISSION']['last'][:4])
        check(quarters,'missing year '+yr)
        folder=root/yr
        if not folder.exists():
            guard(folder,4<<30)
            with tempfile.TemporaryDirectory(dir=root) as temp, connect() as db:
                tmp=Path(temp)
                tests=setup(db)
                vendor_year(db,source,list(cfg['files']['tickers']))
                sec_year(db,yr,quarters)
                match(db)
                db.execute('copy linked to ? (format parquet,compression zstd)',[str(tmp/'links.parquet')])
                report=summarize(db,tmp,prev['byyear'][yr]['rows'],[x for x in exceptions if x[1][:4]==yr])
                save_new(tmp/'对账.json',dict(policy=binding_sha,year=yr,quarters=quarters,tests=tests,**report))
                check(sha(PROGRAM)==cfg['program'] and sha(Path(source))==cfg['files']['insiders'][source],'drift')
                os.rename(tmp,folder)
        r=read(folder/'对账.json')
        check(r['policy']==binding_sha and r['year']==yr and r['quarters']==quarters
              and r['links']==sha(folder/'links.parquet') and r['details']==sha(folder/'异常.json'),'year binding')
        items[yr]=sha(folder/'对账.json')
        print(yr,r['rows'],r['totals']['linkage'],r['exceptions'],flush=True)
    check(set(items)==(set(years) or set(prev['byyear'])),'year scope')
    save_new(root/'分年清单.json',dict(policy=binding_sha,years=items))
    print(root)

if __name__=='__main__':
    with external_output_lock(M/'内部人对账.lock'):
        run(sys.argv[1:])
