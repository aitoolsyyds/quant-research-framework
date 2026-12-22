"""Data requirements only. Never import or run a historical factor calculator."""
from collections import Counter,defaultdict
from pathlib import Path
import json,os,tempfile
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,FIELDS,RULE
from evidence import acquisition,save_new
from input_map import TARGET,BASE,load
from field_state import POLICY as BASE_POLICY
from field_state_check import OUT as CK
from precision_units import OUT as UNITS
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'组件字段质量'/sha(SCRIPT)[:16]
MAP='69e9b8fec9d1583e965d22af485b93f557968a8a2e099a8cee799ce525ecd15b'
STATUS='1565e40a0a74fe5a8080b51d5053cd05a55dceb2b895d23cd46046d6323487f2'
CASH=Path('因子研究与量化选股/因子定义修正')
CASH_VERSIONS=('SHARADAR_BROAD_CASH_MAPPING_RESEARCH_V1','OSAP_CHE_MAPPING_AND_FINANCIAL_NULLS_v2')
HL={'JKP-EXT251:rvolhl_21d','JKP153:bidaskhl_21d','OSAP:2026.10:BidAskSpread'}
HIGH='JKP153:prc_highprc_252d'
MVP={'JKP153:ret_12_1','JKP153:gp_at','TALIB::ROC','TALIB::NATR'}
POLICY=dict(BASE_POLICY,
    目标='核对历史定义、入口、派生依赖与旧映射差异。按字段回查现有质量范围，不求值。',
    范围='527 因子、578 组件、24 定义、13 组、132 月。主批与子批分列，公共输入单列。',
    业务边界='预热长度仅作定义提示。授权、历史身份和整行缺失另核。全表标签不能推断某个旧结果受损。',
    输入='冻结任务表、旧映射、定义、计算器及其现金依赖、公共索引、精度及 B07 字段状态。',
    输出='组件、字段引用、来源和版本、推导与上下文、公共输入、月批次边、差异和未通过理由。',
    判断规则='逐组件按冻结版本补入定义明确字段，单列上下文。R5、R4、R3、R6、R2、R1 依序记录。历史长度待查不推为不足。',
    核验依据='按文件摘要和 source_id + component + formula_version 绑定，按月查批次代码，保留入口和旧映射。',
    异常分类='缺列、现金合并、收益过滤、量价过滤、当月资格池及观察月数。缺版本或未知新增声明暂停该映射。',
    修复方法='保留原清单，追加明确依赖并核实入口，重新核对相应月份、实际证券、时点和下游引用。',
    修复边界='只读核验。无因子值、历史结果变更或研究授权。派生项需原始分项通过后另核。',
    关联影响='候选字段按全库汇总。冲突是否影响证券、月份、版本和具体结果必须另查。',
    独立验收='重读冻结定义、入口和版本，重建批次集合，逐组件比较差异，并从 B07 独立汇总核对。',
    失败恢复='输入或脚本变化保留旧版。中断复核输出及全部绑定，不全的索引不得使用。',
    完成条件='所有源文件、组件、版本和批次对齐。完成对照不赋予使用资格，推导、时点、覆盖和许可另验。')

def scope():
    acquisition()
    ptr=read(TARGET/'待核索引.json')
    p=Path(ptr['path'])
    check(sha(p)==ptr['sha256']==MAP and read(TARGET/'映射回读.json')['map']==ptr,'旧清单漂移')
    pins=read(p)['pins']
    check(sha(PLAN)==pins['plan'] and sha(CK/'字段及用途边界.json')==STATUS,'状态版本')
    paths={str(BASE/n):h for n,h in pins['inputs'].items()}
    paths.update({str(p.parent/n):h for n,h in read(p)['outputs'].items()})
    paths.update(pins['definitions'])
    paths.update(pins['calculators'])
    check(len(pins['definitions'])==24 and len(pins['calculators'])==9,'冻结入口')
    for f in (FIELDS,UNITS/'字段精度约束.json',CASH/'che_corrections_v1.py',CASH/'osap_cash_quality_v2.py',
              TARGET/'映射回读.json',p,CK/'字段及用途边界.json',SCRIPT):
        paths[str(f)]=sha(f)
    common=read(BASE/'公共输入候选索引.json')
    for k,x in common.items():
        f=Path(x['path'])
        check(f.exists(),k)
        if f.is_file():
            h=paths[str(f)]=sha(f)
            check(not x.get('manifest_sha256') or x['manifest_sha256']==h,k)
            x['observed_file_sha256']=h
        else:
            check(k=='fiscal' and f.is_dir(),'未知文件夹')
            x['directory_only']=True
        x['eligible']=False
    check(all(sha(Path(n))==h for n,h in paths.items()),'输入改变')
    return p,dict(plan=sha(PLAN),snapshot=V,version=RULE,paths=paths,common=common,policy=POLICY)

def quality():
    index=read(CK/'字段及用途边界.json')
    check(index['binding']==sha(CK/'范围.json') and len(index['parts'])==255 and not index['eligible'],'B07 范围')
    fields=defaultdict(Counter)
    for key,h in index['parts'].items():
        part=CK/(key.replace('/','-')+'.json')
        check(sha(part)==h,key)
        r=read(part)
        check(r['part']==key,key)
        for k,counts in r['fields'].items():
            check(sum(counts.values())==sum(r['rows'].values()),key)
            fields[key.split('/')[0]+'.'+k].update(counts)
    units=read(UNITS/'字段精度约束.json')
    result={}
    for x in units:
        key=x['table']+'.'+x['field']
        labels=fields[key]
        counts=x['profile']['counts']
        check(sum(labels.values())==counts['positions'],key)
        result[key]=dict(combinations=labels,rows=counts['positions'],blank=counts['blank'],unit=x['unit'],
                         unit_review=x['unresolved'],eligible=False)
    check(len(fields)==len(result)==303 and sum(fields.values(),Counter())==index['field_labels'],'字段范围')
    return result

def raw_declarations(d,lane):
    xs=set()
    for k in ('actual_fields','actual_price_fields','bound_fields','fields'):
        xs.update(d.get(k) or [])
    if d.get('actual_field'):xs.add(d['actual_field'])
    roles=d.get('field_roles',{})
    if isinstance(roles,dict):
        for name,value in roles.items():
            if name.startswith('sharadar.'):xs.add('fundamentals.'+name.split('.',1)[1])
            elif isinstance(value,list):xs.update(value)
    elif isinstance(roles,list):
        for item in roles:
            if isinstance(item,str):xs.add(item)
            else:xs.update(item.get('effective_fields',item.get('actual_fields',[])))
    return sorted({k if '.' in k else ('fundamentals.' if lane in ('fiscal','history2') else 'stocks.')+k for k in xs})

def spec(x,d,fields):
    sid=x['source_id']
    version=d.get('route_version') or d.get('project_version') or d.get('effective_project_version')
    check(version==x['formula_version'] and x['entry'] and x['gate']==['R6'],'定义或旧状态 '+sid)
    formula=d.get('formula') or d.get('formal_formula')
    check(formula,'缺公式 '+sid)
    legacy=set(x['candidate_fields'])
    declared=set(raw_declarations(d,x['lane']))
    context={k for k in declared if k in ('stocks.项目当月证券资格池','stocks.项目已观察月计数及证券资格池')}
    direct=(declared-context)|legacy
    extra=direct-legacy
    need=[]
    if version in CASH_VERSIONS:
        check({'fundamentals.investmentsc','fundamentals.cashneq'}<=direct,sid)
        need.append('cashneq + investmentsc，同期同币种同单位同版本，缺一不可')
    if 'fundamentals.fiscalperiod' in extra:
        check(any('fundamentals.fiscalperiod' in z.get('effective_fields',[]) for z in x['required_roles']['role_bindings']),sid)
        need.append('用生效角色核财报所属期，禁用已被替代的原角色字段')
    if sid in HL:
        check({'stocks.'+f for f in ['high','low','close','volume']}<=direct,sid)
        need.append('高低价估计前的有效量价检查')
    if sid==HIGH:
        check({'stocks.closeadj','stocks.close'}<=direct,sid)
        need.append('收益零值过滤使用 closeadj，价格比使用 close，核对 FF3 参考日和月度无风险收益')
    if x['lane']=='month56' and x['basis']=='derived_role_candidate':
        need.append('按公式规定的月末价格或月收益序列，逐段核验')
    if sid=='JKP153:gp_at':
        need.append('原始年度毛利或营业收入减成本，或四个严格连续离散季度之和，资产取期末非零余额')
    if context:
        need.extend(sorted(k.partition('.')[2] for k in context))
    check(not extra or need,'未解释的依赖 '+sid)
    windows={k:d[k] for k in ('start_bars','minimum_daily_bars','registered_complete_context_bars','first_input_bar',
             'first_output_bar_count','relative_session_offsets','author_windows','calendar_lags','windows','settings_used') if k in d}
    if 'relative_session_offsets' in windows:
        lag=[n for offsets in windows['relative_session_offsets'].values() for n in offsets]
        check(lag and min(lag)>=0,'未来偏移 '+sid)
        windows['span_including_current']=1+max(lag)
    if sid=='JKP153:ret_12_1':
        windows['minimum_month_slots']=x['parameters']['minimum_count']
    missing=sorted(direct-set(fields))
    blockers=(['R4'] if missing else [])+['R6']+(['R2'] if need else [])
    return dict(source_id=sid,component=x['component'],lane=x['lane'],frequency=x['frequency'],formula_version=version,
        formula=formula,interpretation=d.get('verified_formula') or d.get('purpose_and_trigger'),parameters=x['parameters'],
        windows=windows,definition=x['definition'],calculator=x['calculator'],entry=x['entry'],roles=x['required_roles'],
        auxiliary=x['auxiliary_requirements'],legacy=sorted(legacy),declared=sorted(declared-context),added=sorted(extra),
        direct=sorted(direct),derivations=need,missing=missing,conflict_columns=sorted(k for k in direct-set(missing)
        if any('E' in label and n for label,n in fields[k]['combinations'].items())),
        pending=x['pending'],gate=blockers,eligible=False)


def batches(rows,common):
    days=defaultdict(list)
    for item in load('交易日.csv'):
        check(item['trade_date'][:7]==item['month'],'日历键')
        days[item['month']].append(item['trade_date'])
    check(len(days)==132 and all(sorted(set(v))==v for v in days.values()),'日历')
    by_lane=defaultdict(list)
    for x in rows:
        by_lane[x['lane']].append(x)
    keys=[]
    for kind,name in [('main','批次任务表.csv'),('mvp','MVP首批任务表.csv')]:
        for b in load(name):
            dates=days[b['month']]
            check(dates and set(b['input_ids'].split(','))<=set(common),'公共候选')
            if b['frequency']=='monthly':dates=dates[-1:]
            check((dates[0],dates[-1],len(dates))==(b['first_observation'],b['last_observation'],int(b['observation_count'])),'日历 '+b['batch_id'])
            part=by_lane[b['lane']]
            if kind=='mvp':part=[x for x in part if x['source_id'] in MVP]
            check(len(part)==int(b['component_count']) and len({x['source_id'] for x in part})==int(b['indicator_count']),b['batch_id'])
            for x in part:
                check(b['frequency']==x['frequency'],'频率')
                keys.append((b['batch_id'],kind,b['month'],x['lane'],x['source_id'],x['component'],x['formula_version'],
                             dates[0],dates[-1],len(dates),b['input_ids'],x['gate'][0],False))
    check(len(keys)==len(set(keys))==76824,'主批与首批分别对账')
    return keys

def persist(keys):
    target=OUT/'批次关联.parquet'
    with connect() as db:
        sql='select * from read_parquet(?) order by batch_id, source_id, component'
        if not target.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as td:
                t=Path(td)/'links.parquet'
                db.execute("""create table edges as select unnest($1) batch_id,unnest($2) kind,unnest($3) as month,
                        unnest($4) lane,unnest($5) source_id,unnest($6) component,unnest($7) formula_version,
                        unnest($8) first_date,unnest($9) last_date,unnest($10) sessions,unnest($11) inputs,
                        unnest($12) gate,unnest($13) eligible""",[list(c) for c in zip(*keys)])
                db.execute("copy (select * from edges order by batch_id,source_id,component) to ? (format parquet,compression zstd)",[str(t)])
                check(db.execute(sql,[str(t)]).fetchall()==sorted(keys),'临时回读')
                guard(target)
                os.replace(t,target)
        check(db.execute(sql,[str(target)]).fetchall()==sorted(keys),'边集合漂移')
    return sha(target)

def run():
    guard(OUT)
    OUT.mkdir(exist_ok=True,parents=True)
    p,scope_data=scope()
    fields=quality()
    defs={n:read(Path(n))['definitions'] for n in read(p)['pins']['definitions']}
    rows=[spec(x,defs[x['definition']][x['source_id']],fields) for x in read(p.parent/'组件需求.json')]
    keys=batches(rows,scope_data['common'])
    refs={k for x in rows for k in x['direct']}
    check(len(rows)==578 and len({x['source_id'] for x in rows})==527 and len({x['lane'] for x in rows})==13,'分母')
    check(scope_data==scope()[1],'来源发生变化')
    outputs={n:save_new(OUT/n,data) for n,data in [('范围.json',scope_data),('字段状态.json',fields),('组件关联.json',rows)]}
    outputs['批次关联.parquet']=persist(keys)
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,outputs=outputs,edges=len(keys),fields=len(refs),
        by_component=Counter(x['gate'][0] for x in rows),supplemented=sum(bool(x['added']) for x in rows),
        extras=Counter(k for x in rows for k in x['added']),derivation_notes=sum(bool(x['derivations']) for x in rows),
        with_conflict_columns=sum(bool(x['conflict_columns']) for x in rows),eligible=False,
        limits='全库字段交集用于追查，未判定历史取值或批次实际受影响。窗口和推导仅提取明确声明，未证明历史足够或清单完备。')
    path=OUT/'依赖对照.json'
    print(path,save_new(path,result),{k:v for k,v in result.items() if k not in ('outputs','plan','limits')})

if __name__=='__main__':
    with external_output_lock(M/'需求状态.lock'):run()
