"""Validate the 13 official releases and reuse A86's two-child PTY scheduler."""
from hashlib import sha256
import json
from pathlib import Path
import runpy
import shutil
import sys


HERE=Path(__file__).resolve().parent
A86=HERE.parent/'A_MONTH61输入状态守卫与批次调度_v86'/'dispatch_bucket08.py'
assert sha256(A86.read_bytes()).hexdigest()=='c901cf007cc0c9daa9972d3fa210754d16b09a4c8424aede7869fd426dfeef38'
runtime=runpy.run_path(str(A86))
A84,CTL,A85,A85_SHA,dispatch,check_release,THREADS=(runtime[k] for k in (
    'A84','CTL','A85','A85_SHA','dispatch','check_release','TWO_THREADS'))
INDEX_SHA='b69a1fa4ccf5162edaa55e5e64ca744b887bbcf03ab54580de75e5d37e34c7fb'


def load(path,size,sha):
    p=Path(path)
    assert p.is_absolute() and p.resolve()==p
    b=p.read_bytes()
    assert (size is None or len(b)==size) and sha256(b).hexdigest()==sha,p
    return b


def pinned(ref):
    return load(ref['path'],ref['bytes'],ref['sha256'])


def main():
    path=Path(sys.argv[1])
    assert path==CTL/'A87余13年正式计算放行索引_v1.json'
    doc=json.loads(load(path,None,INDEX_SHA))
    assert doc['status']=='A87_THIRTEEN_YEAR_FORMAL_VALUES_RELEASED'
    assert doc['max_parallel_formula_processes']==2 and doc['source_original_reads']==0 and doc['stop_before_efficacy'] is True
    assert shutil.disk_usage(HERE).free>=doc['disk_reserve_bytes']+doc['formula_output_hardmax']
    expected=doc['expected_ready']
    oracle=json.loads(pinned(expected))
    pinned(doc['source_cache'])
    assert Path(doc['launcher']['path'])==A84/'thinrunner.py'
    pinned(doc['launcher'])
    p85=json.loads(load(A85,None,A85_SHA))
    scope={r['year']:r for r in p85['serialized_year_plans']}
    jobs=[]
    seen=set()
    code={}
    for ref in doc['years']:
        release_path=Path(ref['path'])
        assert release_path.parent==CTL
        r=json.loads(pinned(ref))
        year=r['year']
        assert ref['year']==year and year not in seen
        seen.add(year)
        intended=scope[year]
        assert ref['keys']==intended['keys']==r['expected_keys']
        root=A84/f'run_bucket08_{year}_a87'
        assert not root.exists(),f'An A87 producer already started for {year}; no automatic restart.'
        assert r['independent_expectations_ready']==expected
        assert r['independent_expectations_sha256']==expected['sha256']
        assert r['prepared_manifest']==doc['source_cache']
        assert r['raw_original_price_reads']==0 and r['stop_before_efficacy'] is True and r['max_parallel_years']==2
        assert r['peak_rss_cap_bytes']==2*2**30
        check_release(dict(intended,release_fields=dict(intended['release_fields'],run_path=str(root))),r)
        pinned(r['batch_plan'])
        for n,k in (('commit_guard.py','verifier_sha256'),('batch_axis.py','batch_axis_code_sha256'),
                    ('runtime_config.json','runtime_config_sha256')):
            if n not in code:
                code[n]=sha256((A84/n).read_bytes()).hexdigest()
            assert code[n]==r[k]
        argv=list(intended['execution_argv'])
        argv[argv.index('--release')+1]=str(release_path)
        argv[argv.index('--run-dir')+1]=str(root)
        jobs.append(dict(year=year,argv=argv,cwd=str(A84),release=str(release_path),release_sha256=ref['sha256'],
                         keys=ref['keys'],env={**THREADS,'A73_FIRST_YEAR_RELEASE_SHA256':ref['sha256']}))
    assert seen==set(scope) and len(jobs)==13 and sum(j['keys'] for j in jobs)==455182
    with (HERE/'execution_binding.json').open('x') as out:
        json.dump(dict(index=str(path),index_sha256=INDEX_SHA,expected_ready=expected,
                  expected_ready_status=oracle.get('status'),jobs=jobs),out,ensure_ascii=False,indent=2)
        out.write('\n')
    result=dispatch(sorted(jobs,key=lambda j:j['year']),HERE/'production_ptys')
    raise SystemExit(1 if any(r['exit'] for r in result['results']) else 0)


if __name__=='__main__':
    main()
