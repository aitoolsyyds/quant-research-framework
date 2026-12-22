"""Read back D110 control, read ledger and committed table pins without reopening input bodies."""

from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shutil

HERE = Path(__file__).resolve().parent
D109 = HERE.parent / 'D_财报162首201001月统一生产准备_v109'
RUN = D109 / 'real_201001_v1'


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    data = path.read_bytes()
    return dict(path=str(path),bytes=len(data),sha256=hashlib.sha256(data).hexdigest())


def write(path, data):
    with path.open('x') as f:
        json.dump(data,f,ensure_ascii=False,indent=2)
        f.write('\n')


def key_digest(keys):
    return hashlib.sha256(''.join('\t'.join(k)+'\n' for k in sorted(keys)).encode()).hexdigest()


def run():
    terminal = read(HERE/'terminal_receipt.json')
    planned = read(D109/'production_plan.json')
    launch = read(HERE/'launch_receipt.json')
    assert terminal['exit']==int((HERE/'producer_canonical.exit').read_text())
    assert (launch['pid'],launch['pty_session'])==(terminal['pid'],terminal['pty_session'])
    assert launch['start']['release']['sha256']=='d878c7e8315ca9eaf414b48d2d8c6098ca934b5b7b5234310211a4e09785fe57'
    start = []
    returned = []
    commit_events = []
    counts = Counter()
    milestones = {}
    with (RUN/'ledger.jsonl').open() as f:
        for line in f:
            event = json.loads(line)
            label = event['event']
            counts[label] += 1
            if label == 'PREPARED_STARTED':
                start.append((event['path'],event['bytes']))
            elif label == 'PREPARED_RETURNED':
                returned.append((event['path'],event['bytes'],event['sha256']))
            elif label == 'BUCKET_COMMITTED':
                commit_events.append(event)
            else:
                milestones[label] = event
    selected=planned['prepared']
    expected=[(selected[0]['path'],selected[0]['bytes'],selected[0]['sha256'])]
    # Pin-list order is storage metadata order. Actual source calls use the
    # original loader's keys, context, facts and quality sequence per part.
    for off in range(1,len(selected),4):
        group={Path(p['path']).name:p for p in selected[off:off+4]}
        for leaf in ('keys.parquet','report_context.jsonl.gz','facts.parquet','quality.parquet'):
            p=group[leaf]
            expected.append((p['path'],p['bytes'],p['sha256']))
    assert len(expected)==len(set(expected))==709
    starts_match=start==[item[:2] for item in expected[:len(start)]]
    returned_match=returned==expected[:len(returned)]
    if terminal['exit']==0:
        assert starts_match and returned_match
    assert counts['START']==1 and milestones['START']==launch['start']
    assert (launch['first_prepared_return']['path'],launch['first_prepared_return']['bytes'],
            launch['first_prepared_return']['sha256'])==returned[0]
    bucket_axis = defaultdict(list)
    for n in planned['natives']:
        bucket_axis[int(n.split(':',1)[1])%64].append(n)
    sample = set(planned['sample_natives'])
    committed = {}
    files = []
    states = Counter()
    bucket_keysets = []
    assumed_bucket_sizes = Counter()
    for event in commit_events:
        b = event['bucket']
        d = RUN / f'bucket={b:02d}'
        assert b not in committed
        marker = d/'commit.json'
        c = read(marker)
        assert c['period']==planned['period'] and c['decision_at']==planned['decision_at'] and c['origin']=='REAL'
        assert c['status']=='COLUMNAR_BUCKET_ROUNDTRIP_VERIFIED'
        assert c['files']==event['paths']
        assert re.fullmatch('[a-f0-9]{64}',c['typed_rows_sha256'])
        keys = {(n,s,planned['period'],'raw_exact') for n in bucket_axis[b] for s in planned['sources']}
        assert c['key_sha256']==key_digest(keys)
        assert len(keys)==c['keys']==event['keys']==sum(c['states'].values())
        assert c['samples']==len(sample.intersection(bucket_axis[b]))*len(planned['sources'])
        assert set(c['files'])=={'facts','envelopes','leaf_paths','leaves','refs','version_paths','versions'}
        for t,p in c['files'].items():
            path=d/(t+'.parquet')
            assert p['path']==str(path) and path.stat().st_size==p['bytes']
            assert re.fullmatch('[a-f0-9]{64}',p['sha256'])
            files.append(p)
            assumed_bucket_sizes[t]+=p['bytes']
        committed[b]=dict(commit=pin(marker),keys=len(keys),sample_keys=c['samples'],
                          key_sha256=c['key_sha256'],typed_rows_sha256=c['typed_rows_sha256'])
        bucket_keysets.append(keys)
        states.update(c['states'])

    pending = sorted(str(p) for p in RUN.glob('bucket=*.pending'))
    on_disk = {p.name for p in RUN.glob('bucket=*') if not p.name.endswith('.pending')}
    unledgered = sorted(on_disk-{f'bucket={b:02d}' for b in committed})
    total_keys=sum(r['keys'] for r in committed.values())
    sample_keys=sum(r['sample_keys'] for r in committed.values())
    still_expected=[dict(bucket=b,expected_keys=len(n)*len(planned['sources']))
                    for b,n in sorted(bucket_axis.items()) if b not in committed]
    filesize=sum(p.stat().st_size for p in RUN.rglob('*') if p.is_file())
    free=shutil.disk_usage(RUN).free
    result_pin = None
    global_digest = None
    if terminal['exit']==0:
        assert counts['COMPLETE']==1 and 'FAILED_NO_AUTOMATIC_REREAD' not in milestones
        assert not unledgered and not pending and not still_expected
        assert len(start)==len(returned)==709 and sum(x[1] for x in returned)==350760923
        assert len(committed)==64 and total_keys==planned['keys']==420390 and sample_keys==2916
        assert len(files)==448 and len({p['path'] for p in files})==448
        assert key_digest(set().union(*bucket_keysets))==planned['keys_sha256']
        final_path = RUN/'result.json'
        r = read(final_path)
        assert r['status']=='COMPUTED_NOT_INDEPENDENTLY_COMPARED'
        assert r['pid']==terminal['pid'] and r['keys']==total_keys and r['clock']==planned['decision_at']
        assert r['buckets']==[committed[b]['commit'] for b in range(64)] and r['states']==states
        assert r['prepared_objects']==709 and r['prepared_bytes']==350760923
        assert r['threads']==[2,2] and r['rss_bytes']<=planned['caps']['rss_bytes']
        assert filesize<=planned['caps']['output_bytes']
        assert r['original_source_reads']==r['independent_answer_reads']==r['effects']==0
        result_pin=pin(final_path)
        global_digest=r['typed_rows_sha256']
        assert re.fullmatch('[a-f0-9]{64}',global_digest)
    else:
        assert 'COMPLETE' not in milestones
    ch = dict(status='D110_PRODUCER_READBACK_STRUCTURE_COMPLETE' if terminal['exit']==0 else 'D110_FAILED_EVIDENCE_RETAINED',
         started_files=len(start),returned_files=len(returned),returned_bytes=sum(x[1] for x in returned),
         read_trace_exact_plan_prefix=starts_match and returned_match, ledger=pin(RUN/'ledger.jsonl'), event_counts=counts,
         native_exit=terminal['exit'],native_pid=terminal['pid'],pty_session=terminal['pty_session'],
         actual_buckets=len(committed),actual_keys=total_keys,actual_sample_keys=sample_keys,states=states,
         uncommitted=still_expected,pending=pending,unledgered=unledgered,
         producer_result=result_pin,global_typed_rows_sha256=global_digest,known_table_bytes_by_type=assumed_bucket_sizes,
         run_stat_bytes=filesize,disk_free_at_readback_bytes=free,time=datetime.now(timezone.utc).isoformat(),
         producer_milestones=milestones,readback_prepared_body_reads=0,readback_final_table_body_reads=0,
         independent_answer_body_reads=0,formula_effects=0)
    write(HERE/'readback.json',ch)
    write(HERE/'output_index.json',dict(commits=committed,files=files,unfinished=still_expected,
                                        native_exit=terminal['exit'],run_path=str(RUN)))
    print('D110_READBACK',terminal['exit'],len(returned),sum(x[1] for x in returned),len(committed),
          total_keys,sample_keys,filesize,global_digest)


if __name__=='__main__':
    run()
