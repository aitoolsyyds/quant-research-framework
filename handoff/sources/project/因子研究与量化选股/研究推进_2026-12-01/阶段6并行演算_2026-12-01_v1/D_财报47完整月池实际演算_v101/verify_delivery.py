"""Check D101's real result structure and once-read ledger without oracle values."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
import gzip
import json
import os
from pathlib import Path
import re

from run_balance import H,pin,bound

R=H/'real_run_v1'


def extract(p):
    b=p.read_bytes()
    return pin(p,b),b


def obj(p):
    return json.loads(p.read_bytes())


def digest_keys(keys):
    import hashlib
    return hashlib.sha256(''.join('\t'.join(k)+'\n' for k in sorted(keys)).encode()).hexdigest()


def validate(row,card,score):
    assert (row['source_version'],row['project_version'],row['parameters'],row['unit_basis'])==(
        card['source_version'],card['project_version'],card['source_parameters'],card['output_unit'])
    assert row['origin']=='REAL' and row['raw_kind']=='rational_exact'
    assert datetime.fromisoformat(row['signal_available_at'])==score
    assert row['actual_published_at'] is row['actual_available_at'] is None
    assert row['historical_currency_or_entity_proven'] is False
    clocks=[datetime.fromisoformat(ref[k]) for ref in row['used']
            for k in ('native_assumed_available_at','model_anchor_next_session_close') if ref.get(k)]
    clock=row['latest_input_available_at']
    clock=datetime.fromisoformat(clock) if clock else None
    assert all(ref.get('dimension') in ('ARY','ARQ',None) for ref in row['used'])
    assert clock==max(clocks,default=None)
    state=row['state']
    if state=='FINITE':
        v=Fraction(row['raw_exact'])
        assert str(v)==row['raw_exact']==row['raw_value'] and clock is not None and clock<=score
        assert (str(v.numerator),str(v.denominator))==(row['raw_numerator'],row['raw_denominator'])
    else:
        assert state in ('SOURCE_NULL','HELD','REJECTED') and row['reason']
        assert all(row[k] is None for k in ('raw_exact','raw_value','raw_numerator','raw_denominator'))
    return state


def main():
    launch=obj(H/'launch_receipt.json')
    exit_code=int((H/'native.exit').read_text())
    assert exit_code==0
    release=json.loads(bound(launch['real_start']['release']))
    plan=json.loads(bound(release['execution_plan']))
    lr,raw=extract(R/'read_ledger.jsonl')
    ledger=[json.loads(l) for l in raw.splitlines()]
    prepared=[plan['reference_snapshot'],
              *(part['files'][role] for part in plan['prepared_reads']['parts']
                for role in ('keys','report_context','facts','quality'))]
    assert len(prepared)==len({p['path'] for p in prepared})==709
    real_starts=[{k:r[k] for k in ('path','bytes')} for r in ledger if r['event']=='PREPARED_STARTED']
    real_reads=[{k:r[k] for k in ('path','bytes','sha256')} for r in ledger if r['event']=='PREPARED_RETURNED']
    assert real_starts==[{k:p[k] for k in ('path','bytes')} for p in prepared] and real_reads==prepared
    assert sum(r['bytes'] for r in real_reads)==350760923 and ledger[-1]['event']=='D101_COMPLETE'
    ar,raw=extract(R/'premath.json')
    pp=json.loads(raw)
    assert pp['counts']['parts']==177 and pp['counts']['physical_prepared_rows']==874071
    assert pp['financial_catalog_completed'] is False
    br,raw=extract(R/'result.json')
    o=json.loads(raw)
    assert o['arithmetic_acceptance'] is False
    assert o['keys']==121730 and o['prepared_objects']==709 and o['prepared_bytes']==350760923
    assert o['original_source_reads']==o['labels_effects']==o['independent_value_reads']==0
    links={x['path']:x for x in (lr,ar,br)}
    cards={s['source_id']:s for s in plan['operator_cards']}
    expect={(n,s,plan['period'],'raw_exact') for n in plan['targets'] for s in cards}
    seen=set()
    score=datetime.fromisoformat(plan['decision_at'])
    by_source={k:Counter() for k in cards}
    status=Counter()
    issues=Counter()
    commits=o['bucket_commits']
    assert commits==[z['commit'] for z in ledger if z['event']=='BUCKET_COMMITTED'] and len(commits)==64
    for bucket,cp in enumerate(commits):
        c=json.loads(bound(cp))
        links[cp['path']]=cp
        payload=c['payload']
        links[payload['path']]=payload
        assert c['status']=='D93_ATOMIC_VALID_BUCKET' and c['origin']=='REAL' and c['bucket']==bucket
        local=set()
        cs=Counter()
        for line in gzip.decompress(bound(payload)).splitlines():
            r=json.loads(line)
            sid,n=r['source_id'],r['security_id']
            k=n,sid,r['period_id'],r['component_id']
            assert k in expect and k not in seen and int(n.rsplit(':',1)[1])%64==bucket
            state=validate(r,cards[sid],score)
            seen.add(k)
            local.add(k)
            cs[state]+=1
            issues[state,r['reason']]+=1
            by_source[sid][state]+=1
        assert len(local)==c['keys'] and digest_keys(local)==c['expected_keys_sha256'] and dict(cs)==c['states']
        status.update(cs)
    assert seen==expect and len(seen)==121730 and digest_keys(seen)==o['key_digest']==plan['expected_keys_sha256']
    assert dict(status)==o['states'] and all(sum(v.values())==2590 for v in by_source.values())
    assert set(links)=={str(p) for p in R.iterdir()}
    outbytes=sum(Path(p).stat().st_size for p in links)
    timing=(H/'native_run.log').read_text()
    size=int(re.search(r'(\d+)\s+maximum resident set size',timing)[1])
    wall=float(re.search(r'^\s*(\d+\.\d+) real',timing,re.M)[1])
    caps=release['caps']
    assert size<=caps['rss_bytes'] and o['conservative_project_control_bytes']<=caps['control_bytes']
    assert outbytes<=caps['output_bytes']
    data=dict(status='D101_FULL_OUTPUT_AND_INPUT_LEDGER_STRUCTURE_PASS',producer_pid=launch['pid'],
      readback_pid=os.getpid(),native_producer_exit=exit_code,keys=len(seen),key_sha256=o['key_digest'],
      buckets=len(commits),states=dict(status),per_source={k:dict(v) for k,v in by_source.items()},
      primary_reasons=[dict(state=s,reason=r,keys=i) for (s,r),i in issues.most_common()],
      prepared_files=709,prepared_bytes=350760923,selected_records=pp['counts']['selected'],
      producer_peak_rss_bytes=size,producer_wall_seconds=wall,output_bytes=outbytes,
      conservative_control_bytes=o['conservative_project_control_bytes'],
      prepared_porcelain_readback_body_opens=0,independent_value_reads=0,labels_effects=0,
      independent_arithmetic_accepted=False)
    for name,data in [('readback.json',data),('linked_outputs.json',links)]:
        with (H/name).open('x') as f:
            json.dump(data,f,ensure_ascii=False,indent=2)
            f.write('\n')
    print('D101_READBACK',os.getpid(),len(seen),dict(status),size,outbytes,flush=True)


if __name__=='__main__':
    main()
