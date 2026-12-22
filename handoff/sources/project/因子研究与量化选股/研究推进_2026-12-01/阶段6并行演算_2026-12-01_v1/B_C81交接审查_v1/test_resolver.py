"""Metadata-only positive/negative routing tests; no calculation invocation."""
from pathlib import Path
import copy, hashlib, importlib.util, json, resource, time

H = Path(__file__).resolve().parent
C = H.parent/'C81_当前调用与输入输出交接_v2'

def main():
    start = time.monotonic()
    spec = importlib.util.spec_from_file_location('b_review_c81_interface', C/'interface.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    cat = m.Catalog()
    rows = json.loads((C/'effective_variants489.json').read_text())['variants']
    for r in rows:
        actual = cat.resolve(r['source_id'],r['source_version'],r['variant_key'],implementation_version=r['implementation_version'])
        assert actual == r
        actual['source_id'] = 'LOCAL_MUTATION_NOT_PERSISTED'
        assert cat.resolve(r['source_id'],r['source_version'],r['variant_key']) == r
    rejects = []
    r = next(x for x in rows if x['source_id']=='FORMULAIC101:037')
    requests = [
        ('unknown_ID',('FORMULAIC101:037evil',r['source_version'],'exact_AST'),{}),
        ('old_source_version',(r['source_id'],{'version':'OLD'},'exact_AST'),{}),
        ('wrong_variant',(r['source_id'],r['source_version'],'default'),{}),
        ('old037_implementation',(r['source_id'],r['source_version'],'exact_AST'),{'implementation_version':'PROJECT_FORMULAIC037_EXACT_CORR_ORDER_FULL201_V1'}),
        ('WVMA_native_lane',('QLIB::WVMA',cat.sources['QLIB::WVMA']['source_version'],next(x['variant_key'] for x in rows if x['source_id']=='QLIB::WVMA')),{'implementation_version':'QLIB_NATIVE_DEFAULT_2020_DECLARED_INPUT_PREFIX_v1'}),
        ('cross_source_variant',(r['source_id'],r['source_version'],rows[-1]['variant_key']),{}),
    ]
    for label,args,kwargs in requests:
        try:cat.resolve(*args,**kwargs)
        except ValueError as e:rejects.append({'case':label,'error':str(e)})
        else:raise AssertionError(label)
    # Exercise bound-byte rejection without changing any production file.
    fake={'path':str(C/'interface.py'),'bytes':(C/'interface.py').stat().st_size,'sha256':'0'*64}
    try:cat._check(fake)
    except ValueError as e:rejects.append({'case':'wrong_bound_hash','error':str(e)})
    else:raise AssertionError('wrong_bound_hash')
    original=cat.variants[(r['source_id'],r['variant_key'])]
    try:
        denied=copy.deepcopy(original);denied['accepted_default']=False
        cat.variants[(r['source_id'],r['variant_key'])]=denied
        try:cat.resolve(r['source_id'],r['source_version'],r['variant_key'])
        except ValueError as e:rejects.append({'case':'not_accepted_fixture','error':str(e)})
        else:raise AssertionError('not_accepted_fixture')
    finally:cat.variants[(r['source_id'],r['variant_key'])]=original
    report={'status':'PASS_METADATA_ROUTING_ONLY','exact_positive_resolutions':len(rows),'deepcopy_isolation_checks':len(rows),'negative_cases':rejects,
            'seconds':time.monotonic()-start,'peak_rss_native':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            'artifact_bytes_hash_verified_by_resolver':True,'numeric_artifact_decodes':0,'quotes_read':0,'factor_calls':0,'exit_code':0,
            'interface_sha256':hashlib.sha256((C/'interface.py').read_bytes()).hexdigest()}
    (H/'resolver_test_result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(report,ensure_ascii=False))

if __name__=='__main__': main()
