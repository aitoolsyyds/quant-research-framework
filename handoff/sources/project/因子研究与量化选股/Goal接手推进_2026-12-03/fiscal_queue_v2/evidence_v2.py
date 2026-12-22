"""Version-aware read-only evidence; reuse unchanged native and payload verification."""
from pathlib import Path
from types import FunctionType
import ast,importlib.util,json,sys
HERE=Path(__file__).resolve().parent
PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
OLD=PIPE/'validation/automatic_stage_acceptance_v1/evidence.py'
spec=importlib.util.spec_from_file_location('_fiscal_original_evidence',OLD)
old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)

def expected_versions(receipt,policy_pin,periods,context):
    policy,_=old.doc(policy_pin['path'],policy_pin)
    manifest_ref=policy['adapter_controls'].get('author_rule_v2_expectations')
    if manifest_ref is None:
        found=set()
        for ref in receipt['observed']['pins']:
            if Path(ref['path']).name=='READY.json':
                d,_=old.doc(ref['path'],ref)
                old.need(d['status']=='C116_MONTHLY_INDEPENDENT_EXPECTATIONS_READY' and d['effects'] is False,'OLD_EXPECTED_SCOPE')
                found.update(p for p in periods if p in d['months'] and d['months'][p]['keys']==2916 and d['months'][p]['decision_at']==context['months'][p]['decision_at'])
        old.need(found==set(periods),'OLD_EXPECTED_TWO_MONTHS');return
    manifest,_=old.doc(manifest_ref['path'],manifest_ref)
    old.need(manifest['status']=='VERIFIED_ANNUAL_OVERLAP_EXPECTATION_MAP_V2' and manifest['effects'] is False,'NEW_EXPECTED_MAP')
    for p in periods:
        ref=manifest['months'][p]['ready'];matches=[r for r in receipt['observed']['pins'] if r['path']==ref['path']]
        old.need(len(matches)==1 and matches[0]==ref,'EXACT_VERSIONED_RECEIPT_PIN')
        d,_=old.doc(ref['path'],ref);m=d['months'][p]
        old.need(d['status']=='INDEPENDENT_EXPECTATIONS_AUTHOR_RULE_V2' and d['effects'] is False and m['keys']==2916 and m['source_count']==162 and m['native_count']==18 and m['decision_at']==context['months'][p]['decision_at'],'NEW_EXPECTED_SAMPLE_SCOPE')

def verify(context,node,row):
    raw=OLD.read_text();tree=ast.parse(raw);fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='verify');source=ast.get_source_segment(raw,fn)
    begin=source.index('    expected_refs=set()');end=source.index('    refs,months=verify_outputs',begin)
    source=source[:begin]+'    expected_versions(receipt,policy_pin,periods,context)\n'+source[end:]
    namespace=vars(old)|{'expected_versions':expected_versions};exec(compile(source,str(OLD)+':versioned_expected_binding_only','exec'),namespace)
    return namespace['verify'](context,node,row)

def load():
    context=old.load();core=context['core']
    root,limits,nodes,versions=core.load_plan(HERE/'config.json',HERE/'registry.json',verify_inputs=True)
    ready,_=old.doc(HERE/'READY.json');selected={k:nodes[k] for k in ready['changed79']}
    old.need(len(selected)==79 and root==context['root'],'EXACT_VERSIONED79_SCOPE')
    for k,node in selected.items():
        old.periods_for(k);old.need(node['identity']==ready['changed79'][k]['new'],'VERSIONED_TASK_IDENTITY')
    return context|{'nodes':selected,'limits':limits,'versions':versions,'bundle':old.doc(HERE/'READY.json')[1]}

if __name__=='__main__':
    c=load();rows,paused=old.snapshot(c);results=[]
    for key,node in c['nodes'].items():
        row=rows.get(key)
        if row and row['state']=='passed':results.append(verify(c,node,row))
    report=dict(status='VERSIONED79_READONLY_EVIDENCE_SNAPSHOT',verified=results,states={k:r['state'] for k,r in rows.items()},paused=paused,official_write=False)
    (HERE/'evidence_snapshot.json').write_text(json.dumps(report,ensure_ascii=False,indent=2));print('verified passed pairs',len(results))
