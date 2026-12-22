"""Freeze terminal run evidence by checking only authorized control files and local receipts."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys

def read(p):
    return json.loads(Path(p).read_bytes())

def pin(p):
    p=Path(p)
    raw=p.read_bytes()
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def put(p,v):
    with p.open('x',encoding='utf-8') as f:
        json.dump(v,f,ensure_ascii=False,indent=2)
        f.write('\n')

def main():
    index,home,adapter=map(Path,sys.argv[1:4])
    start,end=sys.argv[4:6]
    pty=int(sys.argv[6])
    rc=int(sys.argv[7])
    root=read(index)
    native=read(home/'native_terminal.json')
    assert native['exit_code']==rc and native['parallel']==1
    bindings=[pin(index),pin(adapter/'delivery_manifest.json')]
    assert native['index_sha256']==bindings[0]['sha256']
    count=Counter()
    samples=Counter()
    coverage={}
    failures=[]
    archive_paths=set()
    readset_by_digest={p['sha256']:p for p in root['readsets']}
    assert len(readset_by_digest)==len(native['runs'])==len(root['readsets'])
    for job in native['runs']:
        p=readset_by_digest[job['readset_sha256']]
        assert pin(p['path'])==p and p['path']==job['command'][-2]
        refs=read(p['path'])
        item,=refs['years']
        bucket,y=job['bucket'],job['year']
        assert (bucket,y)==(item['bucket'],item['year'])
        out=Path(job['out'])
        log=Path(job['log'])
        result=out/'result.json'
        bindings.append(p)
        if not result.is_file():
            assert job['exit_code']!=0
            failures.append(dict(bucket=bucket,year=y,pid=job['pid'],exit=job['exit_code'],
                                 evidence=pin(log),failure_class='NO_COMPARISON_RECEIPT'))
            continue
        actual=read(result)
        bindings.append(pin(result))
        assert actual['pid']==job['pid'] and actual['readset_sha256']==p['sha256']
        assert actual['raw_market_opens']==actual['A73_quote_payload_opens']==actual['not_released_results_opened']==actual['labels_or_effects']==0
        budget=actual['real_output_and_oracle_budget']
        assert budget.get('current_payload',0)<=32*2**20 and budget.get('arrow',0)<=256*2**20
        assert actual['peak_rss_bytes']<1024*2**20 and actual['metered_control_bytes']<=64*2**20
        assert sum(f.stat().st_size for f in out.iterdir() if f.is_file())<=64*2**20
        rs=actual['real_output_and_oracle_read_events']
        bypath={r['path']:r for r in rs}
        assert len(bypath)==len(rs) and all(x['opens']==1 for x in rs)
        if job['exit_code']:
            failures.append(dict(bucket=bucket,year=y,pid=job['pid'],exit=job['exit_code'],evidence=pin(result),
                                 failure_class=actual['status'],payload_events=len(rs)))
            continue
        assert actual['status']=='PASS_A97_SCOPED_ANNUAL_RESULT'
        prodfile=Path(item['production_result']['path'])
        assert pin(prodfile)==item['production_result']
        prod,=read(prodfile)['batches']
        prod_pins={p['path']:p for p in prod['output_pins']}
        assert len(prod_pins)==len(prod['output_pins']) and not set(prod_pins)&archive_paths
        archive_paths.update(prod_pins)
        assert set(prod_pins)<=set(bypath)
        for k,pinval in prod_pins.items():
            assert {x:bypath[k][x] for x in ('path','bytes','sha256')}==pinval
        expected_path=Path(read(prod['release']['path'])['independent_expectations_path'])
        expected=pin(expected_path)
        assert expected['sha256']==refs['independent_expected_ready_sha256']==read(prodfile)['independent_expectations_sha256']
        oracle=read(expected_path)['years'][str(y)]
        shared=set(bypath)-set(prod_pins)
        assert len(shared)==6 and all(Path(f).is_relative_to(expected_path.parent) for f in shared)
        compfile=out/f'comparison_{y}.json'
        cp=pin(compfile)
        detail=read(compfile)
        s=actual['years'][str(y)]
        assert s['result_sha256']==cp['sha256'] and s['differences']=={'sample':0,'structure':0}
        assert not detail['structural_differences'] and not detail['independent_sample_differences']
        assert detail['year']==y and detail['full_keys']==s['full_keys']==oracle['full_keys']==prod['actual_keys']
        assert detail['typed_order_wire']['typed_rows']==oracle['full_keys']
        assert s['sample_keys']==detail['numerical_keys']==oracle['sample_keys']
        assert detail['actual_sample_states']==detail['expected_sample_states']==oracle['states']
        assert detail['producer_pid']==prod['pid'] and detail['identity']==prod['identity']
        count.update(detail['all_states']);samples.update(detail['actual_sample_states'])
        coverage[f'{bucket:02}_{y}']=dict(bucket=bucket,year=y,**s,actual_states=detail['all_states'],
             bit_equal_samples=detail['exact_sample_finite_bits'],result_file_reads=len(prod_pins),
             frozen_oracle_file_reads=len(shared),producer_pid=detail['producer_pid'],execution_identity=detail['identity'],
             ordered_leaves_and_schema=detail['typed_order_wire'],modeled_clock_and_locator_counts=detail['modeled_clock_and_locator_counts'],
             comparator_pid=job['pid'],peak_rss_bytes=actual['peak_rss_bytes'],budgets=budget,
             comparator_receipt=pin(result),comparison=cp,expected_ready=expected)
        bindings.extend((cp,expected,item['result_ready'],item['manifest'],item['production_result']))
    assert len({x['execution_identity'] for x in coverage.values()})==len(coverage)
    total=sum(count.values())
    ns=sum(samples.values())
    assert total==sum(x['full_keys'] for x in coverage.values()) and ns==sum(x['sample_keys'] for x in coverage.values())
    if not failures:
        assert rc==0 and total==root['keys'] and ns==root['samples']
    status='PASS_ALL_ADOPTED_A97_ANNUAL_RESULTS' if not failures else 'PARTIAL_RESULTS_PRESERVED'
    put(home/'comparison_summary.json',dict(status=status,formal_keys=total,independent_samples=ns,
        successful_scope=coverage,failures=failures,all_states=count,sample_states=samples,
        max_abs_error=max((x['max_abs_error'] for x in coverage.values()),default=None),
        tolerance={'abs':1e-12,'rel':1e-10},native_wrapper_pid=native['wrapper_pid'],
        pty=pty,first_chunk=start,last_chunk=end,actual_exit=rc,threads=2,parallel=1,
        preflight_notice='Root outer index omits B108 batch status. Original hash and each approved single-year readset were verified before running the unchanged --compare lane sequentially. No numerical body opened in preflight.',
        original_source_opens=0,prepared_cache_opens=0,oracle_recomputed=False,effects=False))
    refs={p['path']:p for p in bindings}
    own=[pin(p) for p in sorted(home.iterdir()) if p.is_file()]
    mf=home/'delivery_manifest.json'
    put(mf,dict(status='FROZEN_B109_REAL_COMPARISON',files=own,linked_evidence=list(refs.values())))
    assert all(pin(x['path'])==x for x in own+list(refs.values()))
    print(json.dumps(dict(status=status,full_keys=total,samples=ns,manifest=pin(mf),
          scope=[(k,j['full_keys'],j['sample_keys'],j['comparator_pid'],j['budgets']) for k,j in coverage.items()],
          differences=sum(sum(x['differences'].values()) for x in coverage.values()),failures=failures),ensure_ascii=False))

if __name__=='__main__':
    main()

