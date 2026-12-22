"""Q06. Compare every frozen quote to the three Kibot modes with explicit evidence gaps."""
import ast
import csv
import os
from decimal import Decimal
from pathlib import Path

from center import M, V, guard, sha, read, check, external_output_lock
from evidence import acquisition, save_new, commit
from governance import WORK, RULE, PLAN, QUEUE, QDIR
from quality import old
from normalize import connect
from quote_check import raw_origin, checked_manifest

CODE = Path(__file__)
MODES = {'split':'close','raw':'closeunadj','full':'closeadj'}
RULES = {
    '目标':'全键核对两个产品表的收盘价、零量状态和旧版异常，分开独立来源有效范围与覆盖缺口',
    '范围':'D003、D004 全量分区。Kibot 三种日线请求分别匹配，未匹配和非唯一身份均保留。',
    '业务边界':'同一代码、历史代码、收盘价相同均不足以证明历史身份。三种口径来自同一供应商，不能互相投票。',
    '输入':'D003/D004、Q03 历史区间线索、Q07 原包与标准化核验、Kibot 按口径重放索引和旧 Q06 索引',
    '输出':'逐键口径对照、历史代码匹配线索、差异与分母、零量冲突、未覆盖以及异常来源标记',
    '判断规则':'按交易日分别比较 close 与 split、closeunadj 与 raw、closeadj 与 full。历史代码只查有没有线索，不自动拼接。',
    '核验依据':'独立供应商原件与校验记录。原始请求名不保证调整基准相同，需对交易所、事件、舍入和收盘机制复查。',
    '容差':'价格以十进制计算。1% 仅复刻旧筛查的严格大于条件。精确相同、其他差额、超过1%分开统计。',
    '异常分类':'无对应行、参照行异常、零量冲突、价格差异或身份不清，不直接判错。未验证范围全部保留。',
    '修复方法':'先核历史交易身份、公司行动及两来源截面，再查原报价。确认原因后按键单独修复。',
    '修复边界':'原索引不变。禁用零价格、错类股、问题参照、其他口径或均值替换，不填正式值。',
    '关联影响':'Q03、Q05、Q06、Q07、Q08、Q19 及依赖价格的研究。无覆盖不能证明未发生交易。',
    '独立验收':'核对全部参照拆股序列与旧缓存，重现原条件和异常键，逐年按输入计数和完整主键复核，合成边界和实际反例测试',
    '失败恢复':'逐分区冻结，恢复时验证程序、输入和结果摘要，遇差异保留旧结果并停止对应登记',
    '完成条件':'全量应用筛查，逐年逐模式对账。历史身份、调整因子与独立原始行情未核全，Q06 仅部分。',
    '持续维护':'新版本按时间、模式、主体与证据变化重验，不合并失效或冲突的历史判断',
}


def price_class(value, ref, flags):
    return f"""case when {ref} is null then 'ABSENT'
                when ({flags}&15)<>0 or {ref}<=0 then 'BAD_REFERENCE'
                when {value}={ref} then 'EXACT'
                when 100*abs({value}-{ref})>abs({ref}) then 'OVER_ONE_PERCENT'
                else 'OTHER_DIFFERENCE' end"""


def test(db):
    cases = [('0.99','1',0,'OTHER_DIFFERENCE'),('1.01','1',0,'OTHER_DIFFERENCE'),
             ('1.010000000001','1',0,'OVER_ONE_PERCENT'),('1','0',1,'BAD_REFERENCE'),
             ('1','1',16,'EXACT'),('1','1',2,'BAD_REFERENCE'),('1',None,None,'ABSENT'),
             ('75009225731642280000','7.500922573164228e+19',0,'EXACT')]
    for a,b,f,label in cases:
        sql = f"select {price_class('p','q','mask')} from (select ?::decimal(36,12) p,?::decimal(36,12) q,?::int mask)"
        check(db.execute(sql,[a,b,f]).fetchall()==[(label,)],'screen boundary')
    return len(cases)


def inputs(proof):
    root = WORK/'行情参照'/('Kibot-'+sha(CODE.with_name('kibot_reference.py'))[:16])
    index = read(root/'核对索引.json')
    kcfg = root/'规则与范围.json'
    check(index['binding']==sha(kcfg) and read(kcfg)['plan']==sha(PLAN),'comparison inputs')
    inputs = {str(p):sha(p) for p in [root/'核对索引.json',kcfg,PLAN,QUEUE]}
    for mode in MODES:
        p = root/(mode+'.json')
        record = read(p)
        check(record['binding']==index['binding'] and record['mode']==mode,'mode mismatch')
        inputs[str(p)] = index['receipts'][mode]
        inputs[record['file']] = record['sha256']
    stocks = read(QDIR/'stocks.json')
    prices = QDIR/'stocks_price_alerts.parquet'
    inputs[str(prices)] = stocks['outputs'][str(prices)]['sha256']
    inputs[str(old/'kibot.parquet')] = stocks['inputs'][str(old/'kibot.parquet')]
    hist = QDIR/'Q03_intervals.json'
    info = read(hist)
    inputs[str(hist)] = sha(hist)
    inputs[info['file']] = info['sha256']
    rows,flags = {},{}
    for t in ('stocks','funds'):
        receipt,flags[t],_,_ = raw_origin(t,proof)
        result = receipt.parent/('分区复核-'+sha(CODE.with_name('quote_check.py'))[:16])/'键级行情复核.json'
        data = read(result)
        check(data['source']==sha(receipt) and data['rows']==proof[t]['rows'] and data['plan']==sha(PLAN),'Q07 binding')
        check(all(sha(result.parent/(y+'.json'))==v for y,v in data['byyear'].items()),'Q07 evidence')
        check(all(data['totals'][k]==0 for k in ('non_numeric','invalid_range','nonpositive_price','negative_volume')),'invalid primary prices')
        inputs[str(result)],inputs[str(receipt)] = sha(result),sha(receipt)
        rows[t]=checked_manifest(t,proof)
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name] and all(sha(Path(p))==h for p,h in inputs.items()),'source drift')
    return root,inputs,rows,flags


def reference(db,folder):
    for mode in MODES:
        db.read_parquet(str(folder/(mode+'.parquet')),hive_partitioning=False).create_view('kb_'+mode)
    db.read_parquet(str(old/'kibot.parquet')).create_view('cached')
    db.read_parquet(str(QDIR/'stocks_price_alerts.parquet')).create_view('legacy')
    db.read_parquet(read(QDIR/'Q03_intervals.json')['file']).create_view('intervals')
    for mode in MODES:
        n = read(folder/(mode+'.json'))['counts']['rows']
        check(db.sql(f'select count(*),count(distinct(ticker,date)) from kb_{mode}').fetchall()==[(n,n)],'Kibot unique')
    replay = db.sql("""select count(*),count(*) filter(k.ticker is null or c.ticker is null),
                  count(*) filter(c.cl is distinct from k.ref_close::double),
                  count(*) filter((c.vol=0) is distinct from ((k.flags&16)<>0)),
                  count(*) filter(c.cl::decimal(36,12)<>k.ref_close)
                  from kb_split k full join cached c using(ticker,date)""").fetchall()[0]
    check(list(replay[:4])==[read(folder/'split.json')['counts']['rows'],0,0,0],'cache difference')
    check(db.sql('select count(*)=count(distinct(ticker,date)) from legacy').fetchall()==[(True,)], 'legacy duplicate')
    return list(replay)


def prepare_year(db,year):
    for mode in MODES:
        db.execute(f"""create or replace temp table ref_{mode} as
                 select * from kb_{mode} where date between '{year}-01-01' and '{year}-12-31'""")
    db.execute(f"""create or replace temp table old_keys as select ticker,date,true alerted from legacy
                     where date between '{year}-01-01' and '{year}-12-31'""")


def precision(db):
    # Check representability of the value, not the length of a scientific mantissa.
    pattern = '([0-9]{1,24}([.][0-9]{1,12})?|[0-9][.][0-9]{1,16}[eE][+]([1][5-9]|2[0-3]))'
    for col in MODES.values():
        check(not db.sql(f"""select 1 from q where "{col}" is null or
              not regexp_full_match("{col}",'{pattern}') limit 1""").fetchall(),'unsupported decimal '+col)
        distinct = db.sql(f"""select distinct "{col}", "{col}"::decimal(36,12)
                            from q where "{col}" ilike '%e%'""").fetchall()
        check(all(Decimal(v)==n for v,n in distinct),'scientific precision loss')


def previous(result,task,binding,source,db):
    old_dir = WORK/'行情参照/逐键交叉-0bc774cbacf75f54'
    part = old_dir/result.name
    if not part.exists():
        return False
    note = old_dir/'精度异常.json'
    check(sha(note)=='47654b83908f1cfa0c6af0eb430ad1bc34307330e0e4a3bf948d2466cf1ba6ec','diagnostic drift')
    evidence = read(note)
    spec = old_dir/'规则与范围.json'
    old_program = old_dir/'quote_cross.py'
    check(sha(old_program)==evidence['program'] and sha(spec)==evidence['binding'] and
          read(spec)['inputs']==source and sha(part)==evidence['parts'][part.name],'old source mismatch')
    def clauses(p):
        functions = {f.name:f for f in ast.parse(p.read_text()).body if isinstance(f,ast.FunctionDef)}
        return [ast.dump(functions[n]) for n in ('price_class','prepare_year')] + [
                ast.dump(stmt) for stmt in functions['evaluate'].body[3:]]
    check(clauses(CODE)==clauses(old_program),'comparison has changed')
    record = read(part)
    check(record['input']==task['expected_sha256'] and record['task']==task['id']
          and record['binding']==evidence['binding'] and sha(Path(record['file']))==record['sha256'],'old evidence')
    db.read_parquet(task['input'],hive_partitioning=False).create_view('q',replace=True)
    precision(db)
    db.read_parquet(record['file'],hive_partitioning=False).create_view('continued',replace=True)
    check(db.sql('select count(*) from q').fetchall()==[(record['counts']['rows'],)],'old count')
    for a,b in [('q','continued'),('continued','q')]:
        check(not db.sql(f'select ticker,date from {a} except all select ticker,date from {b} limit 1').fetchall(),'old key')
    save_new(result,dict(record,binding=binding,continued_from=str(part),source_digest=sha(part)))
    return True


def evaluate(db,t,task,raw,path):
    db.read_parquet(task['input'],hive_partitioning=False).create_view('q',replace=True)
    db.read_parquet(str(raw),hive_partitioning=False).create_view('numeric_flags',replace=True)
    precision(db)
    db.execute(f"""create or replace temp table base as select q.ticker,q.date,
        q.close::decimal(36,12) px,q.closeadj::decimal(36,12) adj,q.closeunadj::decimal(36,12) unadj,
        q.close::double previous_px,n.flags, i.permaticker,i.historical_symbol,i.has_overlap,
        i.flags as history_flags
        from q join numeric_flags n using(ticker,date)
        left join intervals i on i.product='{t}' and i.ticker=q.ticker
        and q.date>=i.valid_from and q.date<i.end_exclusive""")
    db.execute(f"""create or replace temp table review as select b.ticker,b.date,b.permaticker,
         case when b.permaticker is null then 'NO_INTERVAL'
              when b.has_overlap then 'OVERLAP'
              when b.historical_symbol<>b.ticker then 'HISTORY_DIFFERS'
              when b.history_flags<>'' then 'REVIEW' else 'UNPROVEN' end identity_hint,
         b.historical_symbol,alt.ticker is not null as alternative_key,
         {price_class('b.px','s.ref_close','s.flags')} split_state,
         {price_class('b.unadj','u.ref_close','u.flags')} raw_state,
         {price_class('b.adj','f.ref_close','f.flags')} full_state,
         case when s.ticker is null then 'ABSENT' when (s.flags&15)<>0 then 'BAD_REFERENCE'
              when (b.flags&16)<>0 and (s.flags&16)=0 then 'PRIMARY_ZERO_ONLY'
              when (b.flags&16)=0 and (s.flags&16)<>0 then 'REFERENCE_ZERO_ONLY'
              when (b.flags&16)<>0 then 'BOTH_ZERO' else 'BOTH_POSITIVE' end volume_state,
         (b.flags&16)<>0 primary_zero, (b.flags&48)=48 zero_moving,
         (s.flags&16)<>0 reference_zero,
         coalesce(abs(b.previous_px-s.ref_close::double)>abs(s.ref_close::double)*0.01,false) legacy_screen,
         coalesce(100*abs(b.px-s.ref_close)>abs(s.ref_close),false) decimal_screen,
         coalesce(l.alerted,false) old_hit
         from base b left join ref_split s on b.ticker=s.ticker and b.date=s.date
         left join ref_raw u on b.ticker=u.ticker and b.date=u.date
         left join ref_full f on b.ticker=f.ticker and b.date=f.date
         left join ref_split alt on b.historical_symbol<>b.ticker and b.historical_symbol=alt.ticker and b.date=alt.date
         left join old_keys l on l.ticker=b.ticker and b.date=l.date and '{t}'='stocks'""")
    n = db.sql('select count(*) from q').fetchall()[0][0]
    actual = db.sql('select count(*), count(distinct(ticker,date)) from review').fetchall()[0]
    check(actual==(n,n),'missing or multiplied primary key')
    check(not db.sql('select ticker,date from q except all select ticker,date from review limit 1').fetchall(),'missing key')
    if t=='stocks':
        check(db.sql('select count(*) from old_keys').fetchall()==db.sql('select count(*) from review where old_hit').fetchall()
              and not db.sql('select * from review where old_hit<>legacy_screen limit 1').fetchall(),'legacy screen drift')
    fields = ['split_state','raw_state','full_state','identity_hint','volume_state']
    groups = {field:dict(db.sql(f'select {field},count(*) from review group by 1 order by 1').fetchall()) for field in fields}
    check(all(sum(x.values())==n for x in groups.values()),'unaccounted status')
    counts = dict(zip(['rows','legacy','decimal','legacy_only','decimal_only','old_bad_reference','old_alias',
                       'old_unadjusted_exact','alternative_key','alternative_only','zero','zero_moving','zero_moving_reference_positive',
                       'zero_no_reference','three_exact','no_mode','all_three'],db.sql("""select count(*),
          count(*) filter(legacy_screen),count(*) filter(decimal_screen),
          count(*) filter(legacy_screen and not decimal_screen),count(*) filter(not legacy_screen and decimal_screen),
          count(*) filter(old_hit and split_state='BAD_REFERENCE'),count(*) filter(old_hit and identity_hint='HISTORY_DIFFERS'),
          count(*) filter(old_hit and raw_state='EXACT' and split_state<>'BAD_REFERENCE'),
          count(*) filter(alternative_key),count(*) filter(alternative_key and split_state='ABSENT'),
          count(*) filter(primary_zero), count(*) filter(zero_moving),
          count(*) filter(zero_moving and volume_state='PRIMARY_ZERO_ONLY'),
          count(*) filter(primary_zero and volume_state='ABSENT'),
          count(*) filter(split_state='EXACT' and full_state='EXACT' and raw_state='EXACT'),
          count(*) filter(split_state='ABSENT' and full_state='ABSENT' and raw_state='ABSENT'),
          count(*) filter(split_state<>'ABSENT' and full_state<>'ABSENT' and raw_state<>'ABSENT') from review""").fetchall()[0],strict=True))
    temp = path if path.exists() else path.with_suffix('.partial')
    if not path.exists():
        db.execute(f"copy (select * from review order by ticker,date) to '{temp}' (format parquet,compression zstd)")
    db.read_parquet(str(temp),hive_partitioning=False).create_view('stored',replace=True)
    for a,b in [('review','stored'),('stored','review')]:
        check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'classification readback')
    if temp!=path:
        os.replace(temp,path)
    return dict(counts=counts,groups=groups)


def run():
    proof = acquisition()['tables']
    folder,source,files,flags = inputs(proof)
    code = sha(CODE)
    out = WORK/'行情参照'/('逐键交叉-'+code[:16])
    guard(out,10<<30)
    out.mkdir(exist_ok=True)
    with QUEUE.open(encoding='utf-8-sig') as f:
        tasks = [r for r in csv.DictReader(f) if r['parent']=='Q06']
    queue = {(x['dataset'],Path(x['input']).parent.name[5:]):x for x in tasks}
    check(len(queue)==len(tasks) and set(queue)=={(t,y) for t in files for y in flags[t]},'tasks')
    check(all(files[r['dataset']][r['input']]==r['expected_sha256'] for r in tasks),'manifest references')
    binding = save_new(out/'规则与范围.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,program=code,inputs=source,
                tasks=tasks,rule=RULES,mode_fields=MODES,denominator={t:proof[t]['rows'] for t in files}))
    partitions = {}
    totals = {t:{} for t in files}
    groups = {t:{} for t in files}
    with connect() as db:
        tests = test(db)
        cache = reference(db,folder)
        for year in sorted({y for _,y in queue}):
            needed = False
            for t in files:
                if (t,year) not in queue:
                    continue
                task = queue[t,year]
                path = out/(t+'-'+year+'.parquet')
                part = path.with_suffix('.json')
                guard(path,5<<30)
                if not part.exists() and not previous(part,task,binding,source,db):
                    if not needed:
                        prepare_year(db,year)
                        needed = True
                    data = evaluate(db,t,task,flags[t][year],path)
                    save_new(part,dict(**data,binding=binding,task=task['id'],input=task['expected_sha256'],
                                      sha256=sha(path),file=str(path)))
                record = read(part)
                check(record['binding']==binding and record['sha256']==sha(Path(record['file'])) and
                      record['task']==task['id'] and record['input']==sha(Path(task['input'])),'partition drift')
                partitions[part.name]=sha(part)
                for key,n in record['counts'].items():
                    totals[t][key]=totals[t].get(key,0)+n
                for col,items in record['groups'].items():
                    target = groups[t].setdefault(col,{})
                    for state,n in items.items():
                        target[state]=target.get(state,0)+n
            print(year,len(partitions),flush=True)
    check(inputs(proof)[1]==source and sha(CODE)==code,'changed inputs')
    for t,vals in totals.items():
        alerts = read(QDIR/'逐条检查'/(t+'.json'))['counts']
        check(vals['rows']==proof[t]['rows'] and vals['zero']==alerts['Q07_NO_VOLUME'],'task denominator')
        if t=='stocks':
            check(vals['legacy']==alerts['Q06_COMPARE'],'legacy total')
    states = {r['id']:'PARTIAL' for r in tasks}
    check(len(states)==len(partitions),'units')
    receipt = out/'行情交叉范围.json'
    digest = save_new(receipt,dict(plan=sha(PLAN),version=RULE,snapshot=V,states=states,binding=binding,
              tests=tests,partitions=partitions,groups=groups,totals=totals,split_cache=cache,
              limits='口径名只说明请求意图。同源多版本不构成三份独立证据。报价、历史身份、连续性及时间均需进一步核实，全部未发布。'))
    commit({k:(s,receipt) for k,s in states.items()})
    print(receipt,digest,totals)


if __name__=='__main__':
    guard()
    with external_output_lock(M/'行情交叉.lock'):
        run()
