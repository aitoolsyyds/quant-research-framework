"""Q16. Compare 13F detail with the two summary axes, without treating rounding guesses as evidence."""
from center import M,O,V,sha,read,check,guard,external_output_lock
from governance import RULE,WORK,PLAN,QUEUE,FIELDS,bind
from evidence import acquisition,save_new
from normalize import connect
from pathlib import Path
import csv
TYPES='SHR CLL PUT WNT DBT PRF FND UND'.split()
AXES={'holdings_ticker':('ticker','investorid','holders'),'holdings_investor':('investorid','ticker','holdings')}
POLICY={
'目标':'机构、证券两个方向从实际明细独立重算报告持仓数量、持有金额及单位数',
'范围':'每个下载季度和证券类别，八种类别分别保留。证券主档未匹配也参与。',
'业务边界':'同源可证明报表间一致性，不能代替 SEC 13F 原件、修订、证券标识与时点。季度末不是可用日。',
'输入':'三张标准化持仓表、官方主键、字段字典、Q02 例外代码',
'输出':'逐年按方向、指标列示实际行、双向缺键、差异及可恢复明细',
'判断规则':'按季度、代码及类别分组，先验唯一性再比对双方汇总。汇总的零类别必须无持仓且计数、金额、单位均为零。总价值直接对明细比较。',
'核验依据':'官方 descriptions 一位小数的 USD millions 与 unit thousands。两类汇总与明细同源。',
'容差':'计数零容差，原字符串先验小数位，再以十进制定点比较。所有非零差异保留。最接近舍入假设下 0.05×(明细数+1) 仅用于排查，不据此验收。',
'异常分类':'汇总键不符或计数冲突为 E，数值差异和口径待核 P。明细行覆盖单列。',
'修复方法':'按报告季度、申报号、修订、CUSIP、持仓种类和单位与 13F 原表重新勾稽',
'修复边界':'禁止把缺失汇总当零或按总价值配平；不按猜测的舍入方式改数',
'关联影响':'Q02 持仓未匹配、Q03 证券身份、Q14 时点、Q19 应有记录、B05 精度',
'独立验收':'按季度对两方向的记录数、明细合计和主键反连接重验。缺键、不同单位、四舍五入反例。',
'失败恢复':'隔离写入，输入哈希、规则和程序相同的年份按回执重验',
'完成条件':'同源勾稽完成后仍须 SEC 原件、披露时间与未匹配证券处置。此步骤保持部分。',
'持续维护':'新类别、口径、修订、输入或程序变动需重验对应季度'}
def parse_check(db,view,columns):
    tests=[]
    for col,fmt in columns.items():
        tests.append(f"""countif({col} is null or not regexp_full_match({col},'{fmt}'))""")
    row=db.execute('select '+','.join(tests)+' from '+view).fetchall()[0]
    check(not any(row),view+' invalid precision '+str({k:c for k,c in zip(columns,row) if c}))
def compare(db,t,master):
    key,other,suffix=AXES[t]
    raw='holdings'
    numeric='-?[0-9]+([.][0-9])?'
    fields={'totalvalue':numeric}
    entries=[]
    for code in TYPES:
        prefix=code.lower()
        fields.update({prefix+suffix:'[0-9]+',prefix+'value':numeric,prefix+'units':numeric})
        entries.append(f"('{code}',s.{prefix}{suffix}::bigint,s.{prefix}value::decimal(23,1),s.{prefix}units::decimal(23,1))")
    parse_check(db,t,fields)
    db.execute(f"""create or replace temp table parts as
         select date,{key} as code,securitytype as kind,count(*) n,sum(value::decimal(23,1)) v,sum(units::decimal(23,1)) u
         from {raw} group by 1,2,3""")
    db.execute(f"""create or replace temp table totals as
         select date,code,sum(n)::bigint n,sum(v) v from parts group by 1,2""")
    db.execute(f"""create or replace temp table summary as select s.date,s.{key} code,a.* from {t} s,
         lateral (values {','.join(entries)}) as a(kind,reported_count,reported_value,reported_units)""")
    # Joining total-key existence first prevents inventing an all-zero row for a missing summary.
    db.execute(f"""create or replace temp table differences as
      select coalesce(p.date,s.date) as date, coalesce(p.code,s.code) as code,coalesce(p.kind,s.kind) kind,
        coalesce(p.n,0) as n, s.reported_count,coalesce(p.v,0)-s.reported_value dv,coalesce(p.u,0)-s.reported_units du
      from parts p full join summary s using(date,code,kind)""")
    row=db.execute("""select count(*),countif(reported_count is null),countif(n<>reported_count),countif(dv<>0),countif(du<>0),
        countif(abs(dv)*20>n+1),countif(abs(du)*20>n+1),sum(n),sum(reported_count)
        from differences""").fetchall()[0]
    result=dict(zip(['bins','absent_summary_bins','count_mismatch','value_mismatch','units_mismatch','value_outside_hypothesis',
                     'units_outside_hypothesis','rows','reported_positions'],map(int,row),strict=True))
    row=db.execute(f"""select countif(p.code is null),countif(s.{key} is null),countif(p.v<>s.totalvalue::decimal(23,1)),
        countif(abs(p.v-s.totalvalue::decimal(23,1))*20>p.n+1),count(s.{key}),count(p.code)
        from totals p full join {t} s on s.{key}=p.code and s.date=p.date""").fetchall()[0]
    result.update(dict(zip(['summary_only','detail_only','total_mismatch','total_outside_hypothesis','summary_rows','detail_keys'],map(int,row),strict=True)))
    result['unmatched_master_rows']=db.execute(f"""select coalesce(sum(n),0) from totals a anti join {master} b on a.code=b.id""").fetchall()[0][0]
    check(result['bins']==result['summary_rows']*len(TYPES)+result['absent_summary_bins'],'summary shape')
    return result
def run():
    guard(WORK,10<<30)
    plan=read(PLAN)
    check(plan['binding']==bind() and len(POLICY)==16,'drift')
    for f in (FIELDS,QUEUE):check(sha(f)==plan['artifacts'][f.name],'inputs')
    proof=acquisition()['tables']
    worker=Path(__file__)
    root=WORK/'机构持仓勾稽'/sha(worker)[:16]
    root.mkdir(exist_ok=True,parents=True)
    with QUEUE.open(encoding='utf-8-sig') as f:jobs=[x for x in csv.DictReader(f) if x['parent']=='Q16']
    years={}
    for j in jobs:
        y=Path(j['input']).parent.name[5:]
        check(j['dataset'] not in years.setdefault(y,{}),'duplicate')
        years[y][j['dataset']]=j
    check(all(set(v)==set(AXES)|{'holdings'} for v in years.values()),'years')
    catalog=read(O/'05_检索与数据接口/候选目录.json')
    tickers=O/'02_标准化数据/tickers'/V/'manifest.json'
    check(sha(tickers)==proof['tickers']['manifest'] and all(sha(Path(f))==h for f,h in read(tickers)['files'].items()),'tickers')
    binding=save_new(root/'规则与范围.json',dict(snapshot=V,version=RULE,plan=sha(PLAN),rule=POLICY,program=sha(worker),
                       jobs=jobs,master=sha(tickers),domains=TYPES))
    files={}
    with connect() as db:
        db.execute(f"""attach '{catalog['path']}' as cat (read_only)""")
        for kind,op in [('investors','='),('securities','<>')]:
            db.execute(f"""create temp table {kind} as select distinct ticker as id from cat.candidate.tickers
                        where "table" {op} 'holdings_investor'""")
        for year,v in sorted(years.items()):
            guard(root,10<<30)
            target=root/(year+'.json')
            for t,j in v.items():
                check(sha(Path(j['input']))==j['expected_sha256'],'partition hash')
                db.read_parquet(j['input'],hive_partitioning=False).create_view(t,replace=True)
            if not target.exists():
                parse_check(db,'holdings',dict(units='-?[0-9]+([.][0-9])?',value='-?[0-9]+([.][0-9])?'))
                kinds={r[0] for r in db.execute('select distinct securitytype from holdings').fetchall()}
                check(kinds<=set(TYPES),'unexpected type')
                n,distinct_n,quarters=db.execute("""select count(*),count(distinct row(ticker,date,securitytype,investorid)),count(distinct date)
                                  from holdings""").fetchall()[0]
                check(n==distinct_n,'detail duplicates')
                stats={t:compare(db,t,'securities' if t=='holdings_ticker' else 'investors') for t in AXES}
                check(all(x['rows']==n for x in stats.values()),'lost detail')
                check(all(sha(Path(j['input']))==j['expected_sha256'] for j in v.values()),'input drift')
                save_new(target,dict(binding=binding,rows=n,quarters=quarters,stats=stats))
            report=read(target)
            check(report['binding']==binding,'prior year')
            files[target.name]=sha(target)
            print(year,report['rows'],report['stats']['holdings_ticker']['count_mismatch'],flush=True)
    check(sha(worker)==read(root/'规则与范围.json')['program'],'code drift')
    save_new(root/'分年清单.json',dict(files=files,binding=binding))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'持仓核验.lock'):run()
