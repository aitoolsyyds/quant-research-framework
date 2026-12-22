"""Q12/Q13 statement reconciliation. Checks supplier arithmetic and date conventions only."""
import csv
import os
import tempfile
from pathlib import Path

from center import V, M, O, check, guard, read, sha, external_output_lock
from governance import WORK, RULE, PLAN, FIELDS, QUEUE, SNAP, QDIR
from evidence import acquisition, save_new, commit
from normalize import connect
import statement_zip

RULES = {
    '目标':'分开排查缺项、利润等式差异、归母权益口径残差和财报日期错误',
    '范围':'D005 全部年份与 ARQ、ARY、ART、MRQ、MRY、MRT 六个维度，主键逐行核对',
    '业务边界':'归母权益不必等于合并净资产。收入和成本可能使用供应商默认零。MR 日期不是首次可用时间。',
    '输入':'冻结原包与分区、字段字典、原始初筛和候选更正键',
    '输出':'主键、三个有符号差额、空值位图、日期及负资产标志，分年分维度汇总',
    '判断规则':'毛利+成本−收入，营业利润+费用−毛利，资产−负债−归母权益。MR 日期等于期间末，AR 申报日不早于期间末。',
    '核验依据':'本版官方字段定义、原始整数、旧逐键初筛。各项冲突仍须回查申报原件。',
    '容差':'原生整数精确运算。非空非整数停止。单位差额单独列示，不假定舍入或错误。',
    '异常分类':'缺字段及未核口径 P，算式满足不授予 A。冲突须按原件和版本判定。归母差额不自动列错。',
    '修复方法':'核对币种、单位、版本、少数股东权益、成本与费用行及修订，充分证明后另建更正层',
    '修复边界':'禁止配平、替换空值或用另一维度填补。原始快照只读。',
    '关联影响':'Q10–Q14、Q21、毛利、利润率与资产分母，禁止据此直接读取正式数据',
    '独立验收':'Python 整数重读 ZIP，逐键逐结果与 DuckDB 双向多重集对账，复核旧标记及边界反例',
    '失败恢复':'绑定数据与脚本，差异或断盘停止登记。重启复核既有文件和证据。',
    '完成条件':'核对每个原始键、状态与分区。未独立核实申报事实和版本链，父任务只计部分。',
    '持续维护':'版本、字段、规则或上游变化重验相关分区。另查抵消错项及版本间差异。',
}
AMOUNTS = ['revenue','cor','gp','opex','opinc','assets','liabilities','equity']
PK = ['ticker','dimension','date','reportperiod']
KEYS = ','.join(PK)
EXPR = """gp - (revenue - cor) gross_gap, opinc - (gp - opex) operating_gap,
    (assets - liabilities) - equity parent_gap"""


def tests(db):
    examples = [
        ([10, 7, 3, 4, -1, 12, 5, 7], (0,0,0)),
        ([10, 7, 4, 4, -1, 12, 5, 6], (1,-1,1)),
        ([10, None, 3, None, 0, None, 5, 7], (None,None,None)),
        ([10, 0, 10, 4, 6, 12, 15, -3], (0,0,0)),
        ([14500029,-3468729627560,3468744127590,647832,3468743479760,0,0,0], (1,2,0)),
        ([10, -900000, 900010, 5, 900005, 12, 5, 7], (0,0,0)),
    ]
    for values, expected in examples:
        sql = f"select {EXPR} from (values (?,?,?,?,?,?,?,?)) t({','.join(AMOUNTS)})"
        check(db.execute(sql,values).fetchall() == [expected] and statement_zip.calculate(values)==expected, 'case')
    return len(examples)


def compare(db, left, right):
    for x, y in ((left,right),(right,left)):
        mismatch = db.sql(f'select * from {x} except all select * from {y} limit 1').fetchall()
        check(not mismatch, 'row-level discrepancy '+x+' '+y+' '+str(mismatch[:1]))


def freeze():
    proof = acquisition()['tables']['fundamentals']
    item = read(SNAP)['fundamentals']
    plan = read(PLAN)
    check(item['pk'] == PK and all(plan['artifacts'][p.name]==sha(p) for p in (FIELDS,QUEUE)), 'schema')
    meta = O/'02_标准化数据/fundamentals'/V/'manifest.json'
    prior = QDIR/'逐条检查/fundamentals.json'
    old = read(prior)
    check(proof['manifest']==sha(meta)==old['binding']['manifest'] and old['sha256']==sha(Path(old['file'])), 'old scan')
    files = read(meta)['files']
    check(all(sha(Path(p))==h for p,h in files.items()), 'partitions')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs = [r for r in csv.DictReader(f) if r['dataset']=='fundamentals' and r['parent'] in ('Q12','Q13')]
    for code in ('Q12','Q13'):
        subset = [j for j in jobs if j['parent']==code]
        check(len(subset)==len(files) and {j['input']:j['expected_sha256'] for j in subset}==files, code)
    fields = {f['field']:f['source'] for f in read(FIELDS)
              if f['table']=='fundamentals' and f['field'] in AMOUNTS+PK}
    check(len(fields)==12 and 'parent' in fields['equity']['description'], 'definitions')
    programs = {p.name:sha(p) for p in (Path(__file__), Path(statement_zip.__file__))}
    out = WORK/'报表等式'/('-'.join(x[:12] for x in programs.values()))
    guard(out, 3*2**30)
    out.mkdir(parents=True,exist_ok=True)
    cfg = dict(plan=sha(PLAN), version=RULE, snapshot=V, rule=RULES, programs=programs,
               prior=sha(prior), fields=fields, source=proof, partitions=files, blank_bit_order=AMOUNTS,
               tasks=[j['id'] for j in jobs], sql=EXPR)
    return out, save_new(out/'规则与范围.json',cfg), cfg, old, item


def run():
    out, binding, cfg, old, item = freeze()
    files = cfg['partitions']
    proof = cfg['source']
    target = out/'逐键差额.parquet'
    with connect() as db, tempfile.TemporaryDirectory(dir=os.environ['TMPDIR']) as tmp:
        test_count = tests(db)
        db.read_parquet(list(files), hive_partitioning=False).create_view('src')
        db.read_parquet(old['file'], hive_partitioning=False).create_view('prior')
        expressions = [f"""case when {x}='' then NULL
                        when regexp_full_match({x},'-?[0-9]{{1,17}}') then cast({x} as bigint)
                        else error('invalid amount {x}') end as {x}""" for x in AMOUNTS]
        db.execute(f"create temp view parsed as select {KEYS},{','.join(expressions)} from src")
        blanks = '+'.join(f'if({x} is null,{1<<i},0)' for i,x in enumerate(AMOUNTS))
        db.execute(f"""create temp table results as select {KEYS},{EXPR},({blanks})::integer blank_bits,
            case when dimension in ('MRT','MRQ','MRY') then (date<>reportperiod)::int
                 when dimension in ('ART','ARQ','ARY') then (date<reportperiod)::int
                 else error('unknown dimension') end date_issue,
            if(assets<0,1,0) negative_assets from parsed""")
        path = Path(tmp)/'raw.csv'
        rows = statement_zip.export(item,proof['sha256'],path)
        check(rows==proof['rows'], 'raw coverage')
        db.execute(f"""create temp view independent as select {KEYS}, gross_gap::bigint,
            operating_gap::bigint,parent_gap::bigint,blank_bits::int,date_issue::int,negative_assets::int
            from read_csv('{path}', all_varchar=true,header=true,auto_detect=false,delim=',',
            columns={{'ticker':'varchar','dimension':'varchar','date':'varchar','reportperiod':'varchar',
            'gross_gap':'varchar','operating_gap':'varchar','parent_gap':'varchar','blank_bits':'varchar',
            'date_issue':'varchar','negative_assets':'varchar'}})""")
        compare(db,'results','independent')
        old_checks = dict(Q12_GP='abs(gross_gap)>1', Q12_NEGATIVE='negative_assets=1',
                          Q13_PERIOD='date<reportperiod', Q13_DIMENSION="dimension not in ('ARQ','ARY','ART','MRQ','MRY','MRT')")
        for flag,predicate in old_checks.items():
            check(db.sql(f"""select count(*), countif(coalesce({predicate},false)),
              countif(coalesce({predicate},false)<>coalesce((p.mask & {old['bits'][flag]})<>0,false))
              from results r left join prior p using({KEYS})""").fetchall()==[(rows,old['counts'][flag],0)],flag)
        columns = ['rows','gross_missing','gross_exact','gross_unit','gross_larger','operating_missing',
                   'operating_exact','operating_unit','operating_larger','parent_missing','parent_exact',
                   'parent_residual','date_issue','negative_assets']
        groups = [list(r) for r in db.sql("""select left(date,4),dimension,count(*),
                   countif(gross_gap is null), count(*) filter(gross_gap=0), count(*) filter(abs(gross_gap)=1), count(*) filter(abs(gross_gap)>1),
                   countif(operating_gap is null), count(*) filter(operating_gap=0), count(*) filter(abs(operating_gap)=1), count(*) filter(abs(operating_gap)>1),
                   countif(parent_gap is null), count(*) filter(parent_gap=0), count(*) filter(parent_gap<>0),
                   sum(date_issue),sum(negative_assets) from results group by 1,2 order by 1,2""").fetchall()]
        totals = {k:sum(g[i+2] for g in groups) for i,k in enumerate(columns)}
        check({g[0] for g in groups}=={Path(p).parent.name[5:] for p in files} and totals['rows']==rows,'years')
        for g in groups:
            check(g[2]==sum(g[3:7])==sum(g[7:11])==sum(g[11:14]), 'denominator')
        guard(target)
        probe = target if target.exists() else Path(tmp)/'results.parquet'
        if not probe.exists():
            db.execute(f"copy (select * from results order by {KEYS}) to '{probe}' (format parquet,compression zstd)")
        db.read_parquet(str(probe),hive_partitioning=False).create_view('written')
        compare(db,'results','written')
        if probe!=target:
            os.replace(probe,target)
    check(freeze()[1]==binding,'inputs changed')
    receipt = out/'等式及日期核验.json'
    states = {k:'PARTIAL' for k in cfg['tasks']}
    save_new(receipt,dict(plan=cfg['plan'],version=RULE,snapshot=V,states=states,rule=binding,
                 tests=test_count, rows=rows, file=str(target), sha256=sha(target), zip_difference=0,
                 prior_difference=0, columns=['year','dimension']+columns, groups=groups, totals=totals,
                 scope='仅核原包与分区逐键逻辑。全部仍需原件和版本核查，不发布，不授予使用资格。'))
    commit({k:(s,receipt) for k,s in states.items()})
    print(receipt,sha(receipt),totals)


if __name__=='__main__':
    guard()
    with external_output_lock(M/'财报等式.lock'):
        run()
