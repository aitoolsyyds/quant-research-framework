"""Exercise frozen fiscal formulas, cutoff isolation and explicit bucket recovery."""
import json
import os
from pathlib import Path
import sys
from types import ModuleType

import pyarrow as pa
import batch as b


def main(out):
    old,runtime,_,_=b.setup()
    d92=runtime.provider.d92
    real_sources={p['path'] for p in runtime.pins}
    true_opens=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in real_sources:
            true_opens.append(os.fsdecode(args[0]))
            raise ValueError('NO_REAL_PREPARED_FOR_ARTIFICIAL')
    sys.addaudithook(audit)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    out.mkdir()
    m=ModuleType('_d111_artificial')
    fixture=b.D109/'test_unified.py'
    m.__file__=str(fixture)
    raw=fixture.read_bytes()
    frozen=b.bound(b.bound(b.pin(b.D109/'CODE_READY.json',b.D109_READY_SHA)[0])['manifest'])
    assert b.pin(fixture)[0]==frozen['members']['test_unified.py']
    sys.modules['unified_month']=old
    try:
        exec(compile(raw,m.__file__,'exec'),vars(m))
    finally:
        sys.modules.pop('unified_month')
    p=m.material(runtime,out/'synthetic_input','future')
    early=dict(p,period='201002',decision_at='2010-03-01T21:00:01+00:00',expected_keys=324)
    late=dict(p,period='201003',decision_at='2010-04-01T20:00:01+00:00',expected_keys=162,
              targets=['SHARADAR:101'])
    plans={p['period']:p for p in (early,late)}
    runtime.sample_by_month={'201002':['SHARADAR:303'],'201003':['SHARADAR:101']}
    prep=old.prepared_pins(p)
    prepared_bytes=sum(x['bytes'] for x in prep)
    check=[]
    def test(condition,name):
        assert condition,name
        check.append(name)
    def reader():
        return d92.PreparedReader(prep,lambda _:None,prepared_bytes)
    read=reader()
    full=b.prepare(old,runtime,plans,read,'ARTIFICIAL')
    first=old.prepare(runtime,early,reader(),'ARTIFICIAL',1<<30)
    later=old.prepare(runtime,late,reader(),'ARTIFICIAL',1<<30)
    test(len(read.seen)==5 and read.bytes==prepared_bytes,'one_pass_two_months')
    for p,d in ((early,first),(late,later)):
        for n in p['targets']:
            shared=b.month_view(old,p,full,n)
            left=old.calculate_native(runtime,p,shared,'ARTIFICIAL',n)
            right=old.calculate_native(runtime,p,d,'ARTIFICIAL',n)
            test([d92.jsonline(r) for r in left]==[d92.jsonline(r) for r in right],
                 'complete_row_equivalence_'+p['period']+'_'+n)
    test(not any(str(r['filing'])=='2010-03-02' for r in
                 b.month_view(old,early,full,'SHARADAR:101').diagnostics['SHARADAR:101']),
         'later_report_excluded_at_early_cutoff')
    test(any(str(r['filing'])=='2010-03-02' for r in
                 b.month_view(old,late,full,'SHARADAR:101').diagnostics['SHARADAR:101']),
         'later_report_retained_at_later_cutoff')
    wrong=b.month_view(old,early,full,'SHARADAR:101')
    try:
        old.calculate_native(runtime,late,wrong,'ARTIFICIAL','SHARADAR:101')
    except ValueError as e:
        test(str(e)=='D109_WRONG_SCORE_CACHE','wrong_clock_cannot_reuse_selected_view')
    else:
        raise AssertionError('future score cache reused')

    encounter=out/'interrupted'
    encounter.mkdir()
    def cut(e):
        if e['event']=='BUCKET_COMMITTED':
            raise InterruptedError('ARTIFICIAL_AFTER_FIRST_ATOMIC_BUCKET')
    try:
        b.execute(old,runtime,plans,reader(),'ARTIFICIAL',encounter,cut)
    except InterruptedError:
        pass
    scanned=b.inspect_run(old,runtime,plans,encounter,'ARTIFICIAL')
    test(len(scanned['201002']['commits'])==1 and len(scanned['201002']['uncommitted'])==1 and
         len(scanned['201003']['uncommitted'])==1,'one_atomic_commit_survives_interruption')
    commits={m:x['commits'] for m,x in scanned.items()}
    for m,c in commits.items():
        runtime.samples=runtime.sample_by_month[m]
        for cp in c.values():
            descriptor=b.verified_commit(old,runtime,cp,plans[m],'ARTIFICIAL',True)
            f=Path(descriptor['files']['facts']['path'])
            raw=f.read_bytes()
            changed=raw[:-1]+bytes([raw[-1]^1])
            f.write_bytes(changed)
            try:
                b.verified_commit(old,runtime,cp,plans[m],'ARTIFICIAL',True)
            except ValueError as e:
                test(str(e).startswith('D111_BOUND_PIN:'),'same_size_payload_drift_rejected')
            else:
                raise AssertionError('tampered prior commit adopted')
            finally:
                f.write_bytes(raw)

    recovered=out/'recovered'
    recovered.mkdir()
    rr=reader()
    results=b.execute(old,runtime,plans,rr,'ARTIFICIAL',recovered,lambda _:None,commits)
    test(results['201002']['retained_buckets']==1 and results['201002']['new_buckets']==1 and
         results['201003']['new_buckets']==1 and sum(x['keys'] for x in results.values())==486 and
         len(rr.seen)==5 and len(list(recovered.glob('period=*/bucket=*')))==2,
         'resume_only_missing_buckets_with_one_new_prepared_pass')
    reconstructed={m:{c['bucket']:c['commit'] for c in data['buckets']} for m,data in results.items()}
    linked=out/'linked'
    linked.mkdir()
    zero=reader()
    b.execute(old,runtime,plans,zero,'ARTIFICIAL',linked,lambda _:None,reconstructed)
    test(not zero.seen and not list(linked.glob('period=*')),'all_committed_rollup_reuses_metadata_with_zero_prepared_reads')
    test(not true_opens,'no_real_prepared_or_formula_calls')
    b.save(out/'test_summary.json',dict(status='D111_ARTIFICIAL_PASS',checks=check,pid=os.getpid(),
           real_prepared_reads=0,prior_bound_commit_proof='artificial_sha_and_complete_typed_digest',
           artificial_total_keys=486,effects=False))
    print('D111_ARTIFICIAL',os.getpid(),len(check),486)


if __name__=='__main__':
    main(Path(sys.argv[1]).resolve())
