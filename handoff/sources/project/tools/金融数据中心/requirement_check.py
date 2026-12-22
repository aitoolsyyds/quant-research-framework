"""Independent replay against the definition ledger, fiscal operator specs and calendar. No signals."""
import ast,csv,json,re
from pathlib import Path
from collections import Counter,defaultdict
from center import check,guard,read,sha,M,V,external_output_lock
from normalize import connect
from governance import WORK,PLAN,RULE,FIELDS
from field_lookup import Review
from field_state_check import OUT as CK
from evidence import save_new
from input_map import BASE
from requirement_bridge import OUT as CURRENT

ROOT=Path('因子研究与量化选股')
STAGE=ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
COR=ROOT/'因子定义修正'
LEDGER=ROOT/'527指标最终验收/527逐项验收状态.json'
OLD=CURRENT.parent/'b5809203ddb193d6'
SCRIPT=Path(__file__)
OUT=CURRENT/'独立核验'/sha(SCRIPT)[:16]
GROUPS={'TALIB::ROC':'price188','TALIB::NATR':'price77','JKP153:ret_12_1':'month56','JKP153:gp_at':'fiscal'}
def table(name):
    with (BASE/name).open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))

def inputs():
    base=read(CURRENT/'范围.json')
    paths=dict(base['paths'])
    for path in (SCRIPT,LEDGER,STAGE/'C_REAL参考日期RF五项接入_v46/bridge.py',*COR.glob('*.py')):
        paths[str(path)]=sha(path)
    specs={}
    for folder,n in [('D_财报155上下文缺失与合并修复_v31',155),('D_有符号角色七项共享上下文_v32',7)]:
        p=STAGE/folder/'specs.json'
        paths[str(p)]=sha(p)
        d=read(p)['records']
        check(len(d)==n and not d.keys()&specs.keys(),'财务定义集合')
        specs.update(d)
    for sid,v in specs.items():
        for role in ('context','operator'):
            ref=v[role]
            if not ref:
                check(role=='context' and sid in {'OSAP:2026.10:AssetGrowth','JKP153:at_gr1','JKP-EXT251:at_gr3'},sid)
                continue
            check(paths.setdefault(ref['path'],ref['sha256'])==ref['sha256'],sid)
    for d,h in [(OLD,'d55d97c17dbc04e31b92a2a4d7cc05afc248765f87be089b950b81d29aea785d'),
                (CURRENT,'1b5cf3c745e62768be75daf8c10a0390366e0151038326428067f42c65ebdae7')]:
        p=d/'依赖对照.json'
        paths[str(p)]=h
        for name,digest in read(p)['outputs'].items():
            paths[str(d/name)]=digest
    check(all(sha(Path(k))==h for k,h in paths.items()),'来源摘要变化')
    return paths,specs

def fields():
    lookup=Review()
    out=read(CURRENT/'字段状态.json')
    expected={x['table']+'.'+x['field'] for x in read(FIELDS)}
    counts=defaultdict(Counter)
    for part,h in lookup.receipt['parts'].items():
        f=CK/(part.replace('/','-')+'.json')
        check(sha(f)==h,part)
        for col,comb in read(f)['fields'].items():
            counts[part.partition('/')[0]+'.'+col].update(comb)
    check(set(counts)==expected==set(out) and len(out)==303,'字段')
    for k,v in counts.items():
        check(dict(v)==out[k]['combinations'] and out[k]['rows']==sum(v.values()) and not out[k]['eligible'],k)
    return expected,{k for k,v in counts.items() if any(n>0 and 'E' in label for label,n in v.items())}

def role_refs(obj):
    if isinstance(obj,list):
        return set().union(*(role_refs(o) for o in obj))
    if not isinstance(obj,dict):return set()
    return set(obj.get('effective_fields',obj.get('actual_fields',[]))) | set().union(
        *(role_refs(v) for k,v in obj.items() if k not in ('registered_fields','actual_fields','effective_fields')))

def components(rows,specs):
    names,conflicts=fields()
    ledger=read(LEDGER)['definitions']
    check(len(ledger)==527 and Counter(x['source_id'] for x in rows)=={k:v['component_count'] for k,v in ledger.items()},'正式定义分母')
    lookup=lambda rows:{(x['source_id'],x['component']):x for x in rows}
    original=lookup(table('指标与组件.csv'))
    old=lookup(read(OLD/'组件关联.json'))
    current=lookup(rows)
    check(len(current)==len(rows)==578 and current.keys()==old.keys()==original.keys(),'组件主键')
    cash=(COR/'che_corrections_v1.py').read_text()
    tree=ast.parse(cash)
    ids=next(ast.literal_eval(node.value) for node in tree.body if isinstance(node,ast.Assign) and node.targets[0].id=='JKP_CASH_AFFECTED')
    check(len(ids)==11 and "context.value('investmentsc', lag)" in cash and "context.read('investmentsc', lag" in cash,'现金')
    check('broad_cash(context,12)' in (COR/'osap_cash_quality_v2.py').read_text(),'DelCOA')
    ids|={'OSAP:2026.10:'+k for k in ['DelCOA','pchcurrat','currat','salecash']}
    check(set(specs)=={x['source_id'] for x in rows if x['lane']=='fiscal'},'162 财务')
    check({sid for sid,v in specs.items() if ledger[sid]['current_version']!=v['project_version']}==ids,'现金修正版本')
    corrected={}
    fiscal={}
    docs={}
    for key,x in current.items():
        sid=key[0]
        src=original[key]
        definition=ledger[sid]['definition_authority']
        file=LEDGER.parent/definition['file']
        if file not in docs:docs[file]=read(file)['definitions']
        d=docs[file][sid]
        check(str(file)==x['definition'] and sha(file)==src['definition_sha256']==definition['sha256'],sid)
        check(x['formula_version']==src['formula_version']==ledger[sid]['current_version'] and x['calculator']==src['calculator']
              and x['entry']==src['entry'] and x['formula']==(d.get('formal_formula') or d.get('formula')),sid)
        check(x['roles']==json.loads(src['required_roles']) and x['parameters']==json.loads(src['parameters']),sid)
        required=set(x['legacy'])|role_refs(x['roles'])|role_refs(d.get('field_roles'))
        if sid in specs:
            f=specs[sid]
            check(x['roles']['dimensions']==f['dimensions'],sid)
            required|=role_refs(f.get('role_bindings',[]))
            if sid in ids:required|={'fundamentals.cashneq','fundamentals.investmentsc'}
            fiscal[sid]=dict(version=x['formula_version'],historical_operator_version=f['project_version'],
                adapter_required=sid in ids,operator=f['operator'],context=f['context'],dimensions=f['dimensions'],
                strict_four_quarters=f['strict_four_quarters'],modeled_only=f.get('model') or f.get('source_model'),
                effective_roles=f.get('role_bindings',[]),historical_clock_verified=False)
        if sid in {'JKP-EXT251:rvolhl_21d','JKP153:bidaskhl_21d','OSAP:2026.10:BidAskSpread'}:
            check("fields=['high','low','close','volume']" in Path(x['calculator']).read_text(),sid)
            required.update('stocks.'+f for f in ('high','low','close','volume'))
        if sid=='JKP153:prc_highprc_252d':
            check('closeadj' in d['verified_formula'] and "price_index='closeadj'" in (STAGE/'C_REAL参考日期RF五项接入_v46/bridge.py').read_text(),sid)
            required.update(('stocks.closeadj','stocks.close'))
        check(set(x['direct'])==required and required<=names and x['added']==sorted(required-set(x['legacy'])),sid+' 原始依赖')
        check(x['conflict_columns']==sorted(conflicts&required) and not x['eligible'] and x['gate'][0]=='R6',sid+' 质量')
        before=set(old[key]['direct'])
        check(not before-required,sid+' 回退')
        if before!=required:
            check(required-before=={'fundamentals.fiscalperiod'} and 'source_model' in specs[sid],sid)
        if x['added']:corrected[sid]=dict(previous=old[key]['added'],current=x['added'],reason=x['derivations'])
    check(len(docs)==24 and len(corrected)==22 and sum(len(v['current']) for v in corrected.values())==23,'差集')
    return corrected,fiscal

def batch_check(rows):
    cal=defaultdict(list)
    for v in table('交易日.csv'):cal[v['month']].append(v['trade_date'])
    check(set(cal)=={f'{y}-{m:02d}' for y in range(2015,2026) for m in range(1,13)},'月份')
    tasks=table('批次任务表.csv')+table('MVP首批任务表.csv')
    by_id={b['batch_id']:b for b in tasks}
    check(len(by_id)==len(tasks)==2244,'批次重复')
    by_key={(x['source_id'],x['component']):x for x in rows}
    seen=set()
    with connect() as db:
        pairs=db.execute('select * from read_parquet(?)',[str(CURRENT/'批次关联.parquet')]).fetchall()
    for batch,kind,month,lane,sid,component,ver,first,last,n,common,gate,ok in pairs:
        k=kind,sid,component,month
        b=by_id[batch]
        x=by_key[sid,component]
        dates=cal[month] if x['frequency']=='daily' else cal[month][-1:]
        expected='lane = '+lane if kind=='main' else 'source_id = '+sid
        check(b['component_lookup']=='指标与组件.csv where '+expected and b['input_ids']==common and ver==x['formula_version']
            and b['month']==month and b['lane']==lane==x['lane'] and (first,last,n)==(min(dates),max(dates),len(dates))
            and gate=='R6' and ok is False and k not in seen,batch)
        seen.add(k)
    expected={(kind,sid,c,m) for sid,c in by_key for m in cal for kind in (['main','mvp'] if sid in GROUPS else ['main'])}
    check(seen==expected and {x[0] for x in pairs}==set(by_id),'日期覆盖')
    mvp={x['source_id']:x for x in rows if x['source_id'] in GROUPS}
    for k,lane in GROUPS.items():check(mvp[k]['lane']==lane,k)
    mom,gp,roc,natr=[mvp[k] for k in ('JKP153:ret_12_1','JKP153:gp_at','TALIB::ROC','TALIB::NATR')]
    check((mom['parameters']['i'],mom['parameters']['j'],mom['windows']['minimum_month_slots'])==(1,12,13),'动量回溯')
    check(gp['roles']['dimensions']==['ARY','ARQ'] and {'gp','assets','revenue','cor'}<=set(gp['roles']['fields']),'财报')
    check((roc['parameters']['timeperiod'],roc['windows']['start_bars'])==(10,11),'ROC')
    check((natr['parameters']['optInTimePeriod'],natr['windows']['start_bars'])==(14,15),'NATR')
    return dict(months=len(cal),sessions=sum(map(len,cal.values())),edges=Counter(k[0] for k in seen),
        tasks=Counter(t[1] for t in {(x[0],x[1]) for x in pairs}),mvp={k:132 for k in GROUPS})

def run():
    guard(OUT)
    paths,specs=inputs()
    rows=read(CURRENT/'组件关联.json')
    corrected,fiscal=components(rows,specs)
    statistics=batch_check(rows)
    check(all(sha(Path(k))==h for k,h in paths.items()),'审查期间变化')
    OUT.mkdir(exist_ok=True,parents=True)
    refs={n:save_new(OUT/n,obj) for n,obj in [('来源.json',paths),('补充项.json',corrected),('财报依赖.json',fiscal)]}
    result=dict(plan=sha(PLAN),snapshot=V,version=RULE,refs=refs,calendar=statistics,components=len(rows),
        factor_count=len({x['source_id'] for x in rows}),changes=len(corrected),additional_fields=Counter(f for v in corrected.values() for f in v['current']),
        exposed=len({x['source_id'] for x in rows if x['conflict_columns']}),eligible=False,
        status='REQUIREMENTS_ONLY',limits='112 个因子引用至少一个含冲突的字段。全表范围，未核具体窗口，不认定实际取值错误。旧模型时间不能替代历史到达时间。')
    path=OUT/'独立复核.json'
    print(path,save_new(path,result),statistics,result['additional_fields'],result['exposed'])

if __name__=='__main__':
    with external_output_lock(M/'需求状态.lock'):run()
