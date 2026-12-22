"""Reconcile only C100-owned ledgers, commits, output metadata and C98 public scope."""
from collections import Counter
from datetime import datetime,timezone
from hashlib import sha256
from pathlib import Path
import argparse,json,os

H=Path(__file__).resolve().parent
AUTH='81d7c0629350482d27f170d662c88ba30f6a278f7fab0ec6ee19993c5fcc3c43'
PLAN='23244a6a586e3bd2b686ed1a69b79ceb1156d50ed006b8ba1577124e14582cfb'
ROOT=H/'buckets'

def scan():
    p=H.parent/'C_递归77其余63桶排程准备_v98/batch_plan.json'
    raw=p.read_bytes()
    assert sha256(raw).hexdigest()==PLAN
    plan=json.loads(raw); state=Counter(); outputs=Counter(); refs=Counter()
    by={}; seen=set()
    for spec in plan['buckets']:
        k=spec['bucket']; d=ROOT/f'bucket_{k:02d}'
        run=d/'run1'; m=d/'bucket_commit.json'; l=run/'read_ledger.jsonl'
        bind={x['path']:x for x in spec['authorized_parts_candidate']}
        started=set(); returned=set()
        if l.is_file():
            body=l.read_bytes()
            for line in body[:body.rfind(b'\n')+1].splitlines():
                e=json.loads(line); name=e['path']
                assert name in bind and e['bytes']==bind[name]['bytes'] and e['sha256']==bind[name]['sha256']
                if e['event']=='STARTED':
                    assert name not in started and name not in seen
                    started.add(name);seen.add(name)
                else:
                    assert e['event']=='RETURNED' and name in started and name not in returned
                    returned.add(name);outputs['cache_bytes']+=e['bytes']
        outputs['starts']+=len(started);outputs['returns']+=len(returned)
        mark='PENDING'
        if d.is_dir():
            mark='IN_PROGRESS'
            if (d/'run1_failure.json').exists() or (d/'checkpoint_recovery_failure.json').exists():
                mark='FAILED_RETAINED'
        assert not (ROOT/'bucket_00').exists()
        entry=dict(bucket=k,lane=spec['lane'],keys_expected=spec['keys'],cache_starts=len(started),
            cache_returned=len(returned),native_files_seen=len(list(run.glob('*.jsonl.gz'))),
            window_persisted=(run/'window_manifest.json').is_file(),oracle_persisted=(run/'phase0_oracles.json').is_file())
        if m.is_file():
            raw=m.read_bytes(); c=json.loads(raw)
            assert c['authority']==AUTH and c['bucket']==k and c['keys']==spec['keys'] and started==returned==set(bind)
            output=Path(c['output_dir']); assert output.parent==d
            b=(output/'result.json').read_bytes(); item=json.loads(b)
            assert (len(b),sha256(b).hexdigest())==(c['result']['bytes'],c['result']['sha256'])
            assert item['keys']==c['keys'] and item['key_sha256']==spec['key_sha256']
            assert item['native_count']==len(spec['ids']) and [v['native'] for v in item['outputs']]==spec['ids']
            assert item['source_count']==77 and item['components']==107 and item['original_source_reads']==item['effect_calls']==0
            assert sum(item['states'].values())==item['keys'] and item['peak_rss_bytes']<=2<<30
            for v in item['outputs']:
                loc=Path(v['path'])
                assert loc.parent==output and loc.stat().st_size==v['bytes']
                assert (v['bytes'],v['sha256'])==(c['members'][loc.name]['bytes'],c['members'][loc.name]['sha256'])
            mark=c['status']
            outputs.update(keys=item['keys'],complete_natives=item['native_count'],literal_differences=len(item['differences']))
            outputs.update({name:cnt for name,cnt in item['states'].items()})
            refs.update(item['comparisons'])
            entry.update(manifest=dict(path=str(m),bytes=len(raw),sha256=sha256(raw).hexdigest()),states=item['states'],
                         rss=item['peak_rss_bytes'],elapsed=item['time_seconds'])
        entry['status']=mark;state[mark]+=1;by[k]=entry
    lane_status=[]
    for lane in (0,1):
        files=sorted(H.glob(f'lane_{lane}_*_result.json'))
        for f in files:
            data=json.loads(f.read_bytes())
            lane_status.append(dict(lane=lane,pid=data['pid'],status=data['status'],path=str(f)))
    complete=state['COMPLETE_MATCH']+state['COMPLETE_LITERAL_DIFF']==63
    if complete:
        assert outputs['keys']==272850 and outputs['complete_natives']==2550
        assert outputs['starts']==outputs['returns']==719 and outputs['cache_bytes']==3344681805
    return dict(at_utc=datetime.now(timezone.utc).isoformat(),state=state,observed=outputs,comparisons=refs,
        buckets=list(by.values()),terminal_lane_receipts=lane_status,all63_committed=complete,
        stop_before_efficacy=True,body_reads_this_monitor=0)

if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--save',action='store_true')
    args=cli.parse_args()
    report=scan()
    if args.save:
        temp=H/'current_progress.json.pending'
        temp.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
        temp.replace(H/'current_progress.json')
    print(json.dumps({k:v for k,v in report.items() if k!='buckets'},ensure_ascii=False),flush=True)
