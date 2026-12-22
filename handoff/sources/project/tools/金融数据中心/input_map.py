"""Trace frozen input declarations without importing calculators or computing signals."""
from collections import Counter,defaultdict
from pathlib import Path
import json,csv,hashlib
from center import M,O,ROOT,guard,check,read,write,sha,now,external_output_lock
from governance import WORK,PLAN,FIELDS,RULE,csv_out

BASE=ROOT/'因子历史库/规划与交接/2015-2025'
TARGET=WORK/'因子输入'
MVP='903330c8a8f26521d59bdd71855c871f31067731bf4ec4a1436eda8da434f0ab'
def load(name):
    with (BASE/name).open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))

def extract(role):
    refs=set()
    if isinstance(role,list):
        for item in role:refs.update(extract(item))
    if isinstance(role,dict):
        for key,sub in role.items():
            if key=='actual_fields':
                if sub:refs.update(sub)
            elif isinstance(sub,(list,dict)):refs.update(extract(sub))
    return refs

def candidates(c):
    roles=json.loads(c['required_roles'])
    fields=extract(roles)
    basis='explicit_roles'
    auxiliary=[]
    lane=c['lane']
    if lane=='price77' and roles==[]:
        definition=read(Path(c['definition']))['definitions'][c['source_id']]
        check(definition['route_version']==c['formula_version'] and definition['start_bars']>0,'definition conflict')
        fields.update(definition['field_roles'])
        basis='frozen_definition_fields'
        auxiliary.append(dict(start_bars=definition['start_bars'],unit=definition['output_unit']))
    elif lane in ('fiscal','history2'):
        fields.update('fundamentals.'+k for k in roles['fields'])
        fields.update(['fundamentals.dimension','fundamentals.date','fundamentals.reportperiod'])
        auxiliary+=['historical_reporting_currency','filing_availability','accounting_predecessor']
    elif lane=='beta':
        fields.update(roles['fields'])
        auxiliary.append(roles['reference_pool'])
    elif lane=='reference5':auxiliary.append(roles['reference_purpose'])
    elif lane=='month56' and roles.get('field_role'):
        if roles['field_role'] in ('SNAPSHOT_CLOSEADJ_NATIVE_PRICE_INDEX_RETURN','MONTHLY_DECIMAL_RETURN'):
            fields.update(['stocks.closeadj','stocks.date'])
        elif roles['field_role']=='DAILY_ALREADY_SPLIT_ADJUSTED_P':fields.update(['stocks.close','stocks.date'])
        basis='derived_role_candidate'
    elif lane in ('firmage','firmagemom') and roles is None:
        definition=read(Path(c['definition']))['definitions'][c['source_id']]
        check(definition.get('verified_formula') and 'permaticker' in Path(c['calculator']).read_text(),'age source')
        basis='definition_and_code_candidate'
        fields.update(['tickers.permaticker','stocks.date'])
        auxiliary+=['observed_months','left_truncation']
        if lane=='firmagemom':
            fields.update(['stocks.closeunadj','stocks.closeadj'])
            auxiliary+=['monthly_price_index_return_last_observed','eligible_age_price_quintiles']
    return sorted(fields),basis,auxiliary

def build():
    guard(TARGET)
    manifest=read(BASE/'计划清单.json')
    files=dict(manifest['files'])
    files['MVP首批任务表.csv']=MVP
    for name,h in files.items():check(sha(BASE/name)==h,'source drift '+name)
    check(read(PLAN)['artifacts'][FIELDS.name]==sha(FIELDS),'dictionary')
    fields={f"{x['table']}.{x['field']}" for x in read(FIELDS)}
    c=load('指标与组件.csv')
    check(len(c)==len({(x['source_id'],x['component']) for x in c})==578,'components')
    defs={x['definition']:sha(Path(x['definition'])) for x in {y['definition']:y for y in c}.values()}
    calcs={p:sha(Path(p)) for p in sorted({x['calculator'] for x in c})}
    check(len(defs)==24 and all(defs[x['definition']]==x['definition_sha256'] for x in c),'frozen definitions')
    index=defaultdict(list)
    factors=defaultdict(list)
    rows=[]
    for x in c:
        sid=x['source_id']
        refs,basis,aux=candidates(x)
        missing=sorted(set(refs)-fields)
        blockers=[]
        if not refs or not x['entry'] or not x['formula_version']:blockers.append('R5')
        if missing:blockers.append('R4')
        blockers.append('R6')
        out=dict(x,required_roles=json.loads(x['required_roles']),parameters=json.loads(x['parameters']),
            calculator_sha256=calcs[x['calculator']],candidate_fields=refs,auxiliary_requirements=aux,
            unresolved_fields=missing,basis=basis,gate=blockers,eligible=False)
        out['pending']=['eligibility','timing','warmup','historical_scope','unit_and_basis','independent_review','license']
        index[x['lane']].append(out)
        factors[sid].append(out)
        rows.append(out)
    check(len(factors)==527 and len(index)==13,'scope')
    batches=[]
    months={f'{y}-{m:02}' for y in range(2015,2026) for m in range(1,13)}
    for mvp,name in [(False,'批次任务表.csv'),(True,'MVP首批任务表.csv')]:
        batch=load(name)
        lanes={'price188','month56','price77','fiscal'} if mvp else set(index)
        expected={(m,l) for m in months for l in lanes}
        check(len(batch)==len(expected) and {(b['month'],b['lane']) for b in batch}==expected,name)
        for b in batch:
            members=index[b['lane']]
            if mvp:
                sid=b['component_lookup'].split(' = ')[-1]
                members=[x for x in members if x['source_id']==sid]
            check(len(members)==int(b['component_count']) and len(set(x['source_id'] for x in members))==int(b['indicator_count']),b['batch_id'])
            check(b['batch_id']==b['month']+'-'+b['lane']+('-mvp' if mvp else ''),'batch key')
            batches.append({k:b[k] for k in ['batch_id','month','lane','component_lookup','first_observation','last_observation','observation_count','input_ids','specific_inputs','component_count','indicator_count']})
    pins=dict(inputs=files,plan=sha(PLAN),definitions=defs,program=sha(Path(__file__)),calculators=calcs)
    revision=hashlib.sha256(json.dumps(pins,sort_keys=True).encode()).hexdigest()
    outdir=TARGET/revision
    guard(outdir)
    outdir.mkdir(exist_ok=True,parents=True)
    data=outdir/'组件需求.json'
    summary=outdir/'因子需求.csv'
    links=outdir/'批次映射.csv'
    frozen=outdir/'索引.json'
    if frozen.exists():
        prev=read(frozen)
        check(prev['pins']==pins and all(sha(outdir/n)==h for n,h in prev['outputs'].items()),'input map drift')
    else:
        write(data,rows)
        csv_out(links,batches)
        csv_out(summary,[dict(source_id=k,components=len(v),basis=','.join(sorted({c['basis'] for c in v})),
            candidate_fields=','.join(sorted({f for c in v for f in c['candidate_fields']})),
            unresolved=','.join(sorted({f for c in v for f in c['unresolved_fields']})),
            provisional=next(s for s in ['R5','R4','R3','R6','R2','R1'] if any(s in c['gate'] for c in v)),
            authorized=False) for k,v in sorted(factors.items())])
        write(frozen,dict(at=now(),version=RULE,pins=pins,outputs={p.name:sha(p) for p in [data,summary,links]},
            components=len(rows),factors=len(factors),lanes=len(index),batches=len(batches),
            basis=dict(Counter(x['basis'] for x in rows)),fields_pending=sorted({f for x in rows for f in x['unresolved_fields']}),
            scope='Declared and candidate input links. R6 denotes unverified usage. No calculation or approval.'))
    check(read(data)==rows,'readback')
    print(frozen,read(frozen)['basis'],read(frozen)['fields_pending'])
    write(TARGET/'待核索引.json',dict(path=str(frozen),sha256=sha(frozen),version=RULE))
    return frozen
