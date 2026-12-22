"""Read back D98 only. The independent expected-value body is outside this check."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import hashlib
import json
import os
from pathlib import Path
import re

from run_recovery import H

RUN=H/'real_run_v1'


def extract(path,expected=None):
    body=path.read_bytes()
    got=dict(path=str(path),bytes=len(body),sha256=hashlib.sha256(body).hexdigest())
    if expected is not None:
        assert got==expected,path.name
    return got,body


def frozen_object(p):
    return json.loads(extract(Path(p['path']),p)[1])


def keyhash(keys):
    return hashlib.sha256(''.join('\t'.join(x)+'\n' for x in sorted(keys)).encode()).hexdigest()


def validate_row(row,card,score):
    assert (row['source_version'],row['project_version'],row['unit_basis'],row['parameters'])==(
        card['source_version'],card['project_version'],card['output_unit'],card['source_parameters'])
    assert row['origin']=='REAL' and row['raw_kind']=='rational_exact'
    assert datetime.fromisoformat(row['signal_available_at'])==score
    assert row['actual_published_at'] is row['actual_available_at'] is None
    assert row['historical_currency_or_entity_proven'] is False
    allowed={'ARY','ARQ',None} if row['source_id']=='OSAP:2026.10:ChTax' else {'ARQ',None}
    assert all(r.get('dimension') in allowed for r in row['used'])
    clocks=[datetime.fromisoformat(r[k]) for r in row['used']
           for k in ('native_assumed_available_at','model_anchor_next_session_close') if r.get(k)]
    latest=row['latest_input_available_at']
    latest=datetime.fromisoformat(latest) if latest else None
    assert latest==max(clocks,default=None)
    state=row['state']
    if state=='FINITE':
        x=Fraction(row['raw_exact'])
        assert row['raw_value']==row['raw_exact']==str(x)
        assert row['raw_numerator']==str(x.numerator) and row['raw_denominator']==str(x.denominator)
        assert latest is not None and latest<=score
    else:
        assert state in ('SOURCE_NULL','HELD','REJECTED') and row['reason']
        assert all(row[k] is None for k in ('raw_exact','raw_value','raw_numerator','raw_denominator'))
        if state=='SOURCE_NULL':
            assert row['physical_report_absence_proven'] is False
    return state


def main():
    native_exit=int((H/'native.exit').read_text())
    assert native_exit==0
    launch=json.loads((H/'launch_receipt.json').read_bytes())
    release=frozen_object(launch['real_start']['release'])
    plan=frozen_object(release['execution_plan'])
    prior=frozen_object(release['prior_failure'])
    ls,ledger=extract(RUN/'read_ledger.jsonl')
    ledger=list(map(json.loads,ledger.splitlines()))
    read_order=('keys','report_context','facts','quality')
    allow=[plan['reference_snapshot'],
           *(part['files'][lane] for part in plan['prepared_reads']['parts'] for lane in read_order)]
    assert len({f['path'] for f in allow})==709
    starts=[{k:r[k] for k in ('path','bytes')} for r in ledger if r['event']=='PREPARED_STARTED']
    returned=[{k:r[k] for k in ('path','bytes','sha256')} for r in ledger if r['event']=='PREPARED_RETURNED']
    assert starts==[{k:z[k] for k in ('path','bytes')} for z in allow] and returned==allow
    assert sum(x['bytes'] for x in returned)==release['prepared_bytes']==350760923
    assert ledger[0]['event']=='D98_REAL_START' and ledger[-1]['event']=='D98_COMPLETE'
    ps,premath=extract(RUN/'premath.json')
    premath=json.loads(premath)
    assert premath['counts']['parts']==177 and premath['counts']['physical_prepared_rows']==874071
    assert not premath['provider_index_persisted'] and not premath['financial_catalog_completed']
    rs,result=extract(RUN/'result.json')
    result=json.loads(result)
    assert result['keys']==20720 and result['prepared_objects']==709 and result['prepared_bytes']==350760923
    assert result['original_source_reads']==result['labels_effects']==result['independent_value_reads']==0
    assert result['arithmetic_acceptance'] is False
    cards={c['source_id']:c for c in plan['operator_cards']}
    score=datetime.fromisoformat(plan['decision_at'])
    keys={(n,s,plan['period'],'raw_exact') for n in plan['targets'] for s in cards}
    seen=set()
    states=Counter()
    reason=Counter()
    by_source={s:Counter() for s in cards}
    links={x['path']:x for x in (ps,ls,rs)}
    commits=result['bucket_commits']
    assert len(commits)==64 and commits==[r['commit'] for r in ledger if r['event']=='BUCKET_COMMITTED']
    for bucket,commit in enumerate(commits):
        c=frozen_object(commit)
        links[commit['path']]=commit
        pp=c['payload']
        links[pp['path']]=pp
        assert c['bucket']==bucket and c['origin']=='REAL' and c['status']=='D93_ATOMIC_VALID_BUCKET'
        _,z=extract(Path(pp['path']),pp)
        localkeys=set()
        local=Counter()
        for line in gzip.decompress(z).splitlines():
            row=json.loads(line)
            n,s=row['security_id'],row['source_id']
            key=n,s,row['period_id'],row['component_id']
            assert key in keys and key not in seen and int(n.split(':')[-1])%64==bucket
            state=validate_row(row,cards[s],score)
            seen.add(key)
            localkeys.add(key)
            local[state]+=1
            by_source[s][state]+=1
            reason[state,row['reason']]+=1
        assert len(localkeys)==c['keys'] and keyhash(localkeys)==c['expected_keys_sha256'] and dict(local)==c['states']
        states.update(local)
    assert seen==keys and len(seen)==20720 and keyhash(seen)==result['key_digest']==plan['expected_keys_sha256']
    assert result['states']==dict(states) and all(sum(v.values())==2590 for v in by_source.values())
    assert set(links)=={str(p) for p in RUN.iterdir()}
    out_bytes=sum(Path(f).stat().st_size for f in links)
    log=(H/'native_run.log').read_text()
    rss=int(re.search(r'(\d+)\s+maximum resident set size',log)[1])
    wall=float(re.search(r'^\s*(\d+\.\d+) real',log,re.M)[1])
    assert rss<=release['rss_cap'] and out_bytes<=release['output_cap']
    assert result['conservative_project_control_bytes']<=release['control_cap']
    total=prior['prepared_returned_bytes']+result['prepared_bytes']
    assert total==615893662
    detail=dict(status='D98_OUTPUT_AND_INPUT_LEDGER_READBACK_PASS',producer_pid=launch['pid'],readback_pid=os.getpid(),
        producer_native_exit=native_exit,keys=len(seen),states=dict(states),buckets=len(commits),
        key_sha256=result['key_digest'],by_source={s:dict(z) for s,z in by_source.items()},
        primary_reasons=[dict(state=s,reason=r,keys=n) for (s,r),n in reason.most_common()],
        prior_failure_reads=prior['prepared_returned_bytes'],completed_run_reads=result['prepared_bytes'],
        cumulative_prepared_reads=total,completed_run_objects=709,output_bytes=out_bytes,
        peak_rss_bytes=rss,wall_seconds=wall,conservative_project_control_bytes=result['conservative_project_control_bytes'],
        new_prepared_body_reads_by_readback=0,independent_expected_body_reads=0,
        original_source_reads=0,labels_effects=0,arithmetic_comparison_accepted=False)
    for name,data in [('readback.json',detail),('linked_outputs.json',links)]:
        with (H/name).open('x') as f:
            json.dump(data,f,ensure_ascii=False,indent=2)
            f.write('\n')
    print('D98_READBACK',os.getpid(),len(seen),dict(states),rss,total,flush=True)


if __name__=='__main__':
    main()
