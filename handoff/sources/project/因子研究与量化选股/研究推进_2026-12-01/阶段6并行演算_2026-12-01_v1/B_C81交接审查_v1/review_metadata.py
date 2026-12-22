"""B independent metadata audit. No calculation-module import or data-body read."""
from pathlib import Path
import ast, hashlib, importlib.util, json, re, resource, sys, time
from datetime import datetime, timezone

H = Path(__file__).resolve().parent
P = H.parent
C = P / 'C81_当前调用与输入输出交接_v2'
S = P.parent / '阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py'

def load(p):
    return json.loads(Path(p).read_text())

def binding(p):
    p = Path(p)
    return dict(path=str(p), bytes=p.stat().st_size, sha256=hashlib.sha256(p.read_bytes()).hexdigest())

def canonical(x):
    return json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(',', ':'))

def main():
    start = time.monotonic()
    before = {str(p): binding(p) for p in sorted(C.iterdir()) if p.is_file()}
    overlay = load(S.parent/'spec_overlay.json')
    spec_inputs = [S, S.parent/'spec_overlay.json', Path(overlay['base_path'])/'numerical_specs.json', Path(overlay['base_path'])/'manifest.json']
    spec_before = {str(p):binding(p) for p in spec_inputs}
    sources = load(C/'effective_sources81.json')['entries']
    variants = load(C/'effective_variants489.json')['variants']
    spec = importlib.util.spec_from_file_location('b_metadata_specs', S)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)  # inspected, metadata only; no kernels
    expected = {r['source_id']: r for r in m.effective_specs()
                if r['source_id'].startswith(('QLIB::', 'FORMULAIC101:'))}
    actual = {r['source_id']: r for r in sources}
    assert len(sources) == len(actual) == len(expected) == 81 and actual.keys() == expected.keys()
    expected_set, actual_set = set(), set()
    for sid, row in expected.items():
        assert row['source_version'] == actual[sid]['source_version']
        assert row['exact_formula'] == actual[sid]['source_formula']
        assert row['parameters_and_guards'] == actual[sid]['parameters']
        formulas = row['exact_formula'] if sid.startswith('QLIB::') else [row['parameters_and_guards']]
        for v in formulas:
            expected_set.add((sid, canonical(v)))
    for v in variants:
        sid = v['source_id']
        actual_set.add((sid, canonical(v['source_parameters'])))
        assert v['source_version'] == expected[sid]['source_version']
        assert v['configuration'] == actual[sid]['contract']
        assert v['calculation_function'] == actual[sid]['current_call']
        assert v['implementation_version'] == actual[sid]['primary_implementation_version']
    assert len(variants) == len(actual_set) == 489 and expected_set == actual_set
    refs, unbound_acceptances = {}, []
    def walk(x):
        if isinstance(x, dict):
            if {'path','bytes','sha256'} <= x.keys():
                refs[x['path']] = {k:x[k] for k in ('path','bytes','sha256')}
            for v in x.values(): walk(v)
        elif isinstance(x, list):
            for v in x: walk(v)
    for r in sources: walk(r)
    for r in variants:
        walk(r)
        if not isinstance(r['case_acceptance'], dict): unbound_acceptances.append(r['source_id'])
    checked, artifact_stat_only = [], []
    for path, ref in refs.items():
        p = Path(path)
        assert p.stat().st_size == ref['bytes'], path
        # Numeric output bodies are outside this metadata review; reuse accepted lineage.
        if p.suffix == '.parquet' or '/runs/' in path or '/run/' in path:
            artifact_stat_only.append(ref)
        else:
            assert binding(p) == ref, path
            checked.append(ref)
    callable_checks = []
    for r in sources:
        call = r['current_call']
        tree = ast.parse(Path(call['module']['path']).read_text())
        symbols = {x.name for x in tree.body if isinstance(x, ast.FunctionDef)}
        for cls in tree.body:
            if isinstance(cls, ast.ClassDef):
                symbols.update(cls.name+'.'+x.name for x in cls.body if isinstance(x, ast.FunctionDef))
        names = [x.strip() for x in re.split(r'[/+]',call['callable'])]
        assert all(x in symbols for x in names), (r['source_id'],names,symbols)
        callable_checks.append({'source_id':r['source_id'],'symbols':names})
    r = actual['FORMULAIC101:037']
    assert r['primary_implementation_version'] == 'PROJECT_FORMULAIC037_SEPARATE_COMPONENT_DEPENDENCIES_V2'
    assert r['current_call']['module']['path'].endswith('/C_037独立分量修订_v6/components.py')
    w = actual['QLIB::WVMA']
    assert w['primary_implementation_version'] == 'PROJECT_QLIB_WVMA_EXACT_RETURN_PARTIAL_SAMPLE_STD_v1'
    assert w['current_call']['module']['path'].endswith('/stable_wvma.py')
    clarification = load(C/'oracle_metadata_clarification.json')
    assert clarification['numeric_results_changed'] is False
    assert clarification['actual_oracle']['path'].endswith('/C_Formulaic历史价格变化率八项_v6/oracle.py')
    assert set(clarification['source_ids']) == {'FORMULAIC101:'+n for n in ['001','008','014','019','029','034','035','052']}
    after = {str(p): binding(p) for p in sorted(C.iterdir()) if p.is_file() and str(p) in before}
    assert before == after, 'EXISTING_C_METADATA_CHANGED_DURING_REVIEW'
    assert spec_before == {str(p):binding(p) for p in spec_inputs}, 'CURRENT_SPECS_CHANGED'
    result = {'status':'PARTIAL_ACCEPTANCE_BINDINGS_REQUIRED' if unbound_acceptances else 'PASS_METADATA_ONLY',
              'at_utc':datetime.now(timezone.utc).isoformat(), 'source_count':81,'exact_variant_set_count':489,
              'exact_parameters_columns_expressions_equal_current_read_specs':True,
              'callable_symbols':callable_checks,'full_hash_bindings':checked,'accepted_artifacts_stat_only':artifact_stat_only,
              'unbound_acceptance_source_ids':sorted(set(unbound_acceptances)), '037_current_only_v2':True,
              'WVMA_explicit_project_route':True,'eight_oracle_append_only_correction':True,
              'quote_body_reads':0,'numeric_output_body_reads':0,'real_factor_calculations':0,
              'seconds':time.monotonic()-start,'peak_rss_native':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
              'current_read_specs_input_bindings':spec_before,
              'environment':{'python':sys.version,'executable':sys.executable},'exit_code':0}
    for n, data in [('input_bindings_before.json',before),('input_bindings_after.json',after),('review_result.json',result)]:
        (H/n).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ['callable_symbols','full_hash_bindings','accepted_artifacts_stat_only']},ensure_ascii=False))

if __name__ == '__main__': main()
