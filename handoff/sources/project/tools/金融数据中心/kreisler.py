"""KRSL. Reconcile fiscal statements without attributing supplier internals or publishing edits."""
import csv
import hashlib
import json
import re
import zipfile
from pathlib import Path

from center import B, M, V, O, check, guard, sha, read, external_output_lock
from evidence import acquisition, commit, save_new
from governance import PLAN, RULE, WORK, QUEUE, QDIR
from normalize import connect
from review_amounts import clean
import kreisler_cells

ISSUER = '0000056806'
ROOT = O/'01_原始数据源/SEC/原始申报文件/56806'
INDEX = B.parent/'纳斯达克免费数据获取_2026-11-30/raw/submissions.zip'
REPLAY = WORK/'报表等式/4240ede86377-b7828631e929/等式及日期核验.json'
DIGEST = 'bb545212159351264a1e0ba9d571361a447987ef9a57cf6c9520e39a1735bd0d'
RULES = {
    '目标':'复核 KRSL 初筛命中与未报警错值，追踪受影响的财报版本',
    '范围':'全库 ARQ/MRQ 成本比较筛查。KRSL 2002-12 和 2003-12 的当期及比较列，相关年度与滚动窗口。',
    '业务边界':'季度、全年和年内累计分开。十月到十二月是第二财季，年结六月。SEC 接收不是供应商可用时间。',
    '输入':'D005、D002、Q12 逐键复查、SEC 申报名录及原件',
    '输出':'全库成本版本分组、按键标注的隔离更正与冲突、依赖窗口及原件哈希',
    '判断规则':'同一申报号、期间、币种、三个月列。成本与环境补偿分行，毛利=收入减成本，费用含补偿。双列核对营业利润。',
    '核验依据':'SEC 原季报与下一年同比列。同一主体的两次披露不作两个独立上游。全库按代码配对仅作线索。',
    '容差':'美元整数精确匹配，比例留分数，比较累计与单季度时保留全部差额',
    '异常分类':'直接证据与供应商冲突隔离，推导窗口标 E。未取得完整更正链不发布。',
    '修复方法':'只在隔离层替换明确字段，分开核对同比列、年度减累计、四季合计和相关版本',
    '修复边界':'不把异常数字拼接推测当作依据，不用同代码另一版本直接修补，不倒填可用时间',
    '关联影响':'成本、费用、毛利、营业利润、毛利率、衍生季度和滚动窗口。未覆盖后续研究资格。',
    '独立验收':'HTML 单元格分行解析和正文锚点复算交叉核对，比较正常、错误、费用抵消及同表错列反例',
    '失败恢复':'任一来源哈希、金额、上下文或分区漂移即停用对应版本。撤回时去掉本层，原包不变。',
    '完成条件':'仅对实际核对过的季度给出隔离试改。整体维度、全部年份与影响链未全部核清前保持部分。',
    '持续维护':'申报修订、成本口径或识别逻辑变化须重验源单元格和下游全部窗口。',
}

# Exact statement anchors for the original column and comparative column.
QUARTERS = {
    2002: ('Three Months Ended December 31 2002 2001 Revenues $ 3,259,558 $ 5,407,597 '
           'Cost of goods sold 3,468,740 4,549,253 Provision for environmental remediation—recoveries (160,000 ) — '
           'Selling, general and administrative expenses 235,078 232,769 3,543,818 4,782,022 (Loss) income from operations (284,260 ) 625,575'),
    2003: ('Three Months Ended December 31 2003 2002 Revenues $ 2,815,241 $ 3,259,558 '
           'Cost of goods sold Provision for environmental remediation – recoveries 3,195,103 — 3,468,740 (160,000 ) '
           'Selling, general and administrative expenses 204,066 235,078 3,399,169 3,543,818 (Loss) from operations (583,928 ) (284,260 )'),
    2004: ('Three Months Ended December 31, 2004 2003 Revenues $ 3,237,765 $ 2,815,241 '
           'Cost of goods sold 3,376,471 3,195,103 Selling, general and administrative expenses 108,744 204,066 '
           '3,485,215 3,399,169 Loss from operations (247,450 ) (583,928 )'),
}
PERIODS = ('2002-06-30','2002-09-30','2002-12-31','2003-03-31','2003-06-30',
           '2003-09-30','2003-12-31','2004-03-31','2004-06-30','2004-09-30','2004-12-31','2005-03-31')


def filings():
    idx = sha(INDEX)
    check(idx==read(INDEX.with_suffix('.zip.meta.json'))['sha256'], 'SEC index drift')
    with zipfile.ZipFile(INDEX) as z:
        member = z.read('CIK'+ISSUER+'.json')
    company = json.loads(member)
    check(str(company['cik']).zfill(10)==ISSUER and company['name']=='KREISLER MANUFACTURING CORP','issuer')
    recent = company['filings']['recent']
    headers = ['form','reportDate','accessionNumber','filingDate','acceptanceDateTime','primaryDocument']
    papers = {}
    for vals in zip(*(recent[k] for k in headers),strict=True):
        row = dict(zip(headers,vals))
        date = row['reportDate']
        if date not in PERIODS or not row['form'].startswith(('10Q','10K')):
            continue
        check(row['form']==('10KSB' if date.endswith('06-30') else '10QSB') and date not in papers,'amendment or form')
        acc = row['accessionNumber']
        file = acc+'.txt' if row['form']=='10KSB' else row['primaryDocument']
        path = ROOT/acc.replace('-','')/file
        receipt = read(path.with_suffix(path.suffix+'.json'))
        url = 'https://www.sec.gov/Archives/edgar/data/56806/'+acc.replace('-','')+'/'+file
        check(receipt['url']==url and receipt['sha256']==sha(path) and path.stat().st_size==receipt['bytes'], 'filing drift')
        papers[date] = dict(**row, path=str(path), receipt=receipt)
    check(set(papers)==set(PERIODS) and not company['filings']['files'], 'coverage')
    return dict(index=idx, member=hashlib.sha256(member).hexdigest(), filings=papers)


def verify_quarters(papers):
    cells, anchored = {}, {}
    for year, phrase in QUARTERS.items():
        date = str(year)+'-12-31'
        path = Path(papers[date]['path'])
        text = clean(path.read_bytes().decode('utf8','replace'))
        check(text.count(phrase)==1 and 'Kreisler Manufacturing Corporation and Subsidiaries CONSOLIDATED STATEMENTS OF OPERATIONS (Unaudited) '+phrase in text, 'period or issuer')
        cells[year] = kreisler_cells.extract(path,year)
        anchored[date] = dict(position=text.index(phrase), text=phrase)
    claims = {}
    for yr,revenue,cost,total,op in ((2002,3259558,3468740,3543818,-284260),(2003,2815241,3195103,3399169,-583928)):
        expected = dict(revenue=revenue,cor=cost,gp=revenue-cost,opex=total-cost,opinc=op)
        check(op==revenue-total and cells[yr][0]==cells[yr+1][1]==expected,'comparative or arithmetic')
        check(cells[yr][1]!=expected and cells[yr+1][0]!=expected,'wrong year control')
        claims[str(yr)+'-12-31'] = expected
    return claims, anchored


def bridges(papers):
    # Annual, six-month and nine-month cost series, each with prior-year comparative.
    facts = {}
    for date, row in papers.items():
        if date.endswith('09-30'):
            continue
        body = clean(Path(row['path']).read_bytes().decode('utf8','replace'))
        yr = int(date[:4])
        period = {'06-30':f'Three years ended June 30, {yr}', '12-31':'Six Months Ended December 31,?',
                  '03-31':'Nine Months Ended March 31,?'}[date[5:]]
        pattern = (period+fr' {yr} {yr-1}(?: {yr-2})? (?:Revenues|Sales) (?:\$ [0-9,]+ ){{2,3}}'
                   r'Cost of goods sold ([0-9,]+) ([0-9,]+)')
        hits = list(re.finditer(pattern,body,re.I))
        check(len(hits)==1, 'bridge date '+date)
        m = hits[0]
        current, prior = [int(v.replace(',','')) for v in m.groups()]
        facts[date] = dict(cost=current, comparative=prior, position=m.start(), anchor=m.group())
    for date,fact in facts.items():
        last_year = str(int(date[:4])-1)+date[4:]
        if last_year in facts:
            check(fact['comparative']==facts[last_year]['cost'], 'restated cumulative amount')
    return facts


def source_files(acq, table):
    manifest = O/'02_标准化数据'/table/V/'manifest.json'
    check(sha(manifest)==acq[table]['manifest'], 'manifest')
    files = read(manifest)['files']
    check(all(sha(Path(p))==h for p,h in files.items()), 'partition drift')
    return list(files)


def run():
    check(sha(REPLAY)==DIGEST, 'Q12 binding')
    replay = read(REPLAY)
    check(replay['plan']==sha(PLAN) and sha(Path(replay['file']))==replay['sha256'], 'prior results')
    acq = acquisition()['tables']
    files = source_files(acq,'fundamentals')
    tickers = source_files(acq,'tickers')
    source = filings()
    scripts = {p.name:sha(p) for p in (Path(__file__),Path(kreisler_cells.__file__),Path(__file__).with_name('review_amounts.py'))}
    out = WORK/'申报逐项核对'/'KRSL'/('-'.join(h[:10] for h in scripts.values()))
    guard(out,2**30)
    out.mkdir(exist_ok=True,parents=True)
    cfg = dict(plan=sha(PLAN),version=RULE,snapshot=V,programs=scripts,prior=DIGEST,
               rule=RULES,archive={k:acq[k] for k in ('fundamentals','tickers')},sec=source,
               expected={'financial':replay['rows'],'statements':len(PERIODS),'direct_quarters':2,'versions':['ARQ','MRQ']})
    binding = save_new(out/'规则与范围.json',cfg)
    papers = source['filings']
    verified, anchors = verify_quarters(papers)
    facts = bridges(papers)
    with connect() as db:
        db.read_parquet(files,hive_partitioning=False).create_view('reports')
        db.read_parquet(tickers,hive_partitioning=False).create_view('issuers')
        db.read_parquet(replay['file'],hive_partitioning=False).create_view('prior')
        identity = db.sql("""select permaticker,name,currency,secfilings from issuers
                            where ticker='KRSL' and "table"='fundamentals'""").fetchall()
        check(len(identity)==1 and identity[0][:3]==('122330','KREISLER MANUFACTURING CORP','USD')
              and identity[0][3].endswith('CIK='+ISSUER), 'security or currency')
        db.execute("""create temp table paired as
            with pairs as (select ticker,reportperiod,
              count(*) filter(dimension='ARQ') ca,count(*) filter(dimension='MRQ') cm,
              max(cor) filter(dimension='ARQ') ar, max(cor) filter(dimension='MRQ') mr
              from reports where dimension in ('ARQ','MRQ') group by 1,2)
            select *, case when ca<>1 or cm<>1 then 'NO_UNIQUE_PAIR'
                    when ar='' or mr='' then 'MISSING'
                    when ar=mr then 'SAME'
                    when ar='0' or mr='0' then 'ONE_ZERO'
                    when (ar::bigint<0)<>(mr::bigint<0) then 'SIGN_CHANGE'
                    else 'DIFFERENT' end as kind from pairs""")
        groups = [list(r) for r in db.sql('select kind,count(*),sum(ca),sum(cm) from paired group by 1 order by 1').fetchall()]
        check(sum(r[2]+r[3] for r in groups)==sum(g[2] for g in replay['groups'] if g[1] in ('ARQ','MRQ')), 'universe discrepancy')
        index = out/'季度成本版本线索.parquet'
        tmp = index if index.exists() else index.with_suffix('.part')
        if not index.exists():
            db.execute(f"copy (select * from paired order by ticker,reportperiod) to '{tmp}' (format parquet,compression zstd)")
        db.read_parquet(str(tmp),hive_partitioning=False).create_view('written')
        for a,b in [('paired','written'),('written','paired')]:
            check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'index readback')
        if tmp!=index:
            tmp.replace(index)
        columns = ['ticker','dimension','date','reportperiod','revenue','cor','gp','opex','opinc','grossmargin','fxusd','gross_gap','operating_gap']
        query = f"""select {','.join(columns)} from reports join prior using(ticker,dimension,date,reportperiod)
                    where ticker='KRSL' and reportperiod between '2002-06-30' and '2005-03-31' order by 1,2,3,4"""
        rows = [dict(zip(columns,r,strict=True)) for r in db.sql(query).fetchall()]
    changes = []
    for period, claim in verified.items():
        direct = [r for r in rows if r['reportperiod']==period and r['dimension'] in ('ARQ','MRQ')]
        check(len(direct)==2 and {r['dimension'] for r in direct}=={'ARQ','MRQ'}, 'ambiguous filing')
        for r in direct:
            ar = r['dimension']=='ARQ'
            check(r['fxusd']=='1.0' and int(r['revenue'])==claim['revenue'] and
                  r['date']==(papers[period]['filingDate'] if ar else period),'unit/date')
            deps = [period,str(int(period[:4])+1)+'-12-31']
            changes.extend(dict(id=f"KRSL-{period}-{r['dimension']}-{field}",key=[r[k] for k in columns[:4]],
                    permaticker='122330',cik=ISSUER,field=field,old=r[field],new=str(value),unit='USD',
                    sources=deps,reason='同季度原报及次年比较列一致，金额分行复原并核对营业利润',
                    status='E',review='CELL_AND_STATEMENT_MATCH',enabled=False,available_at=None,
                    affected=['gp','cor','opinc','opex','grossmargin','subsequent_quarter','rolling_windows'])
                    for field,value in claim.items() if int(r[field])!=value)
    check(len(changes)==7 and {c['key'][1] for c in changes}=={'ARQ','MRQ'}, 'changed field count')
    windows = []
    for r in rows:
        day,dim = r['reportperiod'],r['dimension']
        if day<'2002-12-31' or not (dim.endswith('T') or (dim.endswith('Q') and day.endswith('06-30'))):
            continue
        year = int(day[:4])
        if dim.endswith('Q'):
            interim = str(year)+'-03-31'
            ref = facts[day]['cost']-facts[interim]['cost']
            deps = [day,interim]
        elif day.endswith('06-30'):
            ref, deps = facts[day]['cost'], [day]
        elif day.endswith('09-30'):
            windows.append(dict(row=r,reason='另查三个月累计可比口径',status='P'))
            continue
        else:
            fiscal = str(year-int(day.endswith('03-31')))+'-06-30'
            ref = facts[fiscal]['cost']+facts[day]['cost']-facts[day]['comparative']
            deps = [fiscal,day]
        windows.append(dict(row=r, sec_bridge=ref, sources=deps, cost_delta=int(r['cor'])-ref,
                            status='E' if ref!=int(r['cor']) else 'P', enabled=False))
    candidates = [r for r in rows if abs(r['gross_gap'])>1]
    check(len(candidates)==replay['totals']['gross_larger']==4,'original screen')
    check(source_files(acq,'fundamentals')==files and sha(PLAN)==cfg['plan'] and filings()==source,'evidence changed')
    with QUEUE.open(encoding='utf-8-sig') as f:
        check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'frozen tasks')
        years = {r['date'][:4] for r in rows if r['reportperiod'] in verified and r['dimension'].endswith('Q')}
        jobs = {j['id']:'PARTIAL' for j in csv.DictReader(f) if j['dataset']=='fundamentals'
                and j['parent'] in ('Q10','Q11','Q21') and Path(j['input']).parent.name[5:] in years}
    check(len(jobs)==3*len(years),'evidence scope')
    receipt = out/'原件对照及隔离更正.json'
    report = dict(plan=cfg['plan'],version=RULE,snapshot=V,states=jobs,rule=binding,
                  issuer=list(identity[0]),quarter_pairs=groups,index=str(index),index_sha256=sha(index),
                  anchors=anchors,direct=verified,original_hits=candidates,changes=changes,
                  bridges=facts,dependencies=windows,raw_scope=rows,published=False,
                  rollback='取消本层引用即可，原文件和正式库未改动。',
                  limits='同一申报体系。只复核两个季度的指定金额。年度减累计与四季加总可能有分类差异。缺少历史到达及全面版本核实，禁止作为正式更正或直接赋予使用资格。')
    save_new(receipt,report)
    commit({k:(s,receipt) for k,s in jobs.items()})
    print(receipt,sha(receipt),groups,len(changes),len(windows),len(jobs))


if __name__=='__main__':
    guard()
    with external_output_lock(M/'财报KRSL.lock'):
        run()
