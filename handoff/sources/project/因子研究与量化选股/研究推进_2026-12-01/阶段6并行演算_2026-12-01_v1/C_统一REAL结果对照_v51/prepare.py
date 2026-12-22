"""Control-only C51 preparation. Never opens a comparison or input payload."""
from pathlib import Path
import hashlib, importlib.util, json, os, resource, sys, time
H=Path(__file__).resolve().parent
N=H.parent
C=H/'owned_control'
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
    spec=importlib.util.spec_from_file_location('c51_output',N/'B_阶段6统一调用_v18/output_handling.py')
    m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
    out=m.OutputRoot(H,32*1024**2)
    p=json.loads((C/'A_统一REAL真实供给复用计划_v49__family_reuse_plan.json').read_bytes())
    cb=(C/'D_REAL统一计算入口_v46__catalog.json').read_bytes();cat=json.loads(cb)
    sources=set();pins={};families={};specs={};keycounts={};keyhash=hashlib.sha256()
    for family,f in p['families'].items():
        ids=f['source_ids'];assert not sources.intersection(ids);sources.update(ids)
        scope=cat['real_scope_bindings'][family];count=0
        for sid in ids:
            rec=cat['records'][sid];assert rec['batch_id']==family
            native_ids=scope.get('output_ids_by_source',{}).get(sid,scope['output_ids'])
            assert len(native_ids)==len(set(native_ids))
            for security in sorted(native_ids):
                for component in rec['components']:
                    kind=rec['raw_kind_contract']
                    if type(kind)is dict:kind=kind[component]
                    if type(kind)is list:kind=kind[rec['components'].index(component)]
                    kind={'float':'float64','decimal':'decimal80_text'}.get(kind,kind)
                    key=(sid,security,component,'202012',rec['parameters'],kind)
                    keyhash.update((json.dumps(key,sort_keys=True,separators=(',',':'))+'\n').encode());count+=1
            specs[sid]={'family':family,'source_version':rec['source_version'],'project_version':rec['effective_project_version'],'parameters':rec['parameters'],'components':rec['components'],'kind':rec['raw_kind_contract'],'native_variant_binding':rec.get('native_variant_binding'),'contract_hash':rec['contract_hash'],'scope_output_ids':native_ids}
        refs=[]
        for r in f['comparison_only']:
            ref={k:r[k]for k in ('path','bytes','sha256')}
            if ref['path']in pins:assert pins[ref['path']]==ref
            pins[ref['path']]=ref
            # Stat only. No payload SHA/body access during preparation.
            assert Path(ref['path']).stat().st_size==ref['bytes']
            refs.append(ref)
        families[family]={'sources':ids,'expected_rows':count,'comparison_only':refs,'payload_bytes':sum(r['bytes']for r in refs),'scope_binding':scope,'producer_manifest':f['producer_manifest']}
        keycounts[family]=count
    assert len(sources)==527 and len(p['skip6'])==6 and sources==set(cat['records'])
    dyn=families['DYNAMIC34']['comparison_only']
    effective=[r for r in dyn if r['path'].endswith('/033_native_key_effective.json')]
    assert len(effective)==1 and not any(Path(r['path']).name=='FORMULAIC101_033.parquet'for r in dyn)
    readset={'status':'CONTROL_ONLY_READSET_NOT_REAL_COMPARISON_AUTHORIZATION','sources':527,'skip6':p['skip6'],'catalog_sha256':sha(cb),'families':families,'unique_files':len(pins),'planned_old_result_bytes':sum(x['bytes']for x in pins.values()),'expected_rows':sum(keycounts.values()),'expected_key_sha256':keyhash.hexdigest(),'key_order':'A49 family/source order, native ID sorted, registered component order','body_reads':0,'old_results_are':'comparison only after corresponding new family computed; never calculate inputs','DYNAMIC033_effective':effective[0]}
    out.write_json('compare_readset.json',readset);out.write_json('source_bindings.json',specs)
    pending={'status':'PENDING_REAL_COMPARISON_BINDINGS','items':[
        'D47 final runner/code/commit/output manifest pins after computation. Current candidate SHA retained separately.',
        'Per-source accepted float atol/rtol + exact receipt/version, for any non-bitwise equality. No guessed epsilon.',
        'Finite legacy states enumerated; exact HELD/REJECTED substate enums need frozen emitter/contract binding, unknown enums reported.',
        'FISCAL parameters carry provenance: validate accepted_spec_sha256 separately; cannot equate to request parameters.',
        'Thin HISTORY parquet lacks source/project/kind metadata: exact producer/file/contract binding required; mark metadata-bound, not observed.',
        'Missing component_id can use an explicitly single-component source binding only; multi-component omissions report mismatch.',
        'Physical input/reference/pool lineage must match approved scope. New context/logical hashes have different definitions; do not compare hash text as value equivalence.',
        'Legacy raw format extraction remains family-specific; no REAL sample opened to infer unknown shape.'
    ],'real_payload_reads':0,'future_comparison':'new explicit controller scope after actual new output; this prep adds no user-managed approval mechanism'}
    out.write_json('pending_bindings.json',pending)
    print(json.dumps({'pid':os.getpid(),'sources':len(sources),'files':len(pins),'old_bytes_planned':readset['planned_old_result_bytes'],'rows':readset['expected_rows'],'family_rows':keycounts,'body_reads':0}),flush=True)
if __name__=='__main__':main()
