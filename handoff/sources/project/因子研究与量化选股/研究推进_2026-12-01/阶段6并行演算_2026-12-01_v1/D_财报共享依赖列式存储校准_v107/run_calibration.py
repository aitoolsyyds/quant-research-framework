"""Run the two explicitly scoped D107 passes; no factor execution."""
import argparse
from collections import Counter
from datetime import datetime,timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time

import pyarrow as pa

from fiscal_codec import H,Decoder,Encoder,SCHEMAS,VERSION,key,line,require,wire,read_tables,write_tables
from inventory import RELEASE,RELEASE_SHA,body,control,pin,write

OUT=H/'candidate_v1'


def rss():
    n=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return n if sys.platform=='darwin' else n*1024


def stat_bytes(r):
    return sum(p.stat().st_size for p in r.rglob('*') if p.is_file())


def limit(r,p):
    c=p['authority']
    available=shutil.disk_usage(H).free
    require(available>=c['disk_reserve_bytes'],'D107_RESERVE')
    size=stat_bytes(r)
    require(size<=c['output_cap_bytes'],'D107_OUTPUT_CAP')
    require(rss()<=c['rss_cap_bytes'],'D107_RSS_CAP')
    return size


def inputs(manifest_sha):
    manifest,m=control(H/'execution_code_manifest.json')
    require(m['sha256']==manifest_sha and manifest['synthetic_exit']==0,'D107_FROZEN_PUBLIC_CODE')
    for name,p in manifest['members'].items():
        require(Path(p['path'])==H/name,'D107_SAME_WORK_ROOT')
        body(H/name,p)
    plan,_=control(H/'input_plan.json',manifest['members']['input_plan.json'])
    _,rl=control(RELEASE,plan['release'])
    require(rl['sha256']==RELEASE_SHA,'D107_AUTHORITY_SHA')
    p=[z['input'] for b in plan['buckets'] for z in b['inputs']]
    require(len(p)==len({i['path'] for i in p})==320 and sum(x['bytes'] for x in p)==267750105
           and [b['bucket'] for b in plan['buckets']]==list(range(64)),'D107_TOTAL_INPUTS')
    pa.set_cpu_count(plan['authority']['threads'])
    pa.set_io_thread_count(plan['authority']['threads'])
    return plan,m


class Once:
    def __init__(self,allowed,note):
        self.pin={x['path']:x for x in allowed}
        self.seen=set()
        self.note=note
        self.bytes=0

    def take(self,p):
        path=Path(p).resolve()
        name=str(path)
        require(self.pin.get(name) is not None and name not in self.seen,'D107_SCOPE_OR_REPEATED_READ')
        f=self.pin[name]
        st=path.stat()
        require(st.st_size==f['bytes'],'D107_INPUT_STAT_SIZE')
        self.seen.add(name)
        self.note({'event':'READ_STARTED','path':name,'bytes':f['bytes']})
        raw,d=body(path,f)
        after=path.stat()
        require((st.st_mtime_ns,st.st_ino)==(after.st_mtime_ns,after.st_ino),'D107_CONCURRENT_INPUT_CHANGE')
        self.bytes+=len(raw)
        self.note(dict(d,event='READ_RETURNED'))
        return raw


def old_rows(example,reader):
    f=example['input']
    data=reader.take(f['path'])
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as pipe:
        for raw in pipe:
            yield json.loads(raw)


def keys_hash(keys):
    return hashlib.sha256(''.join('\t'.join(k)+'\n' for k in sorted(keys)).encode()).hexdigest()


def package_pin(path,new_path):
    with path.open('rb') as f:
        h=hashlib.file_digest(f,'sha256').hexdigest()
    return dict(path=str(new_path),bytes=path.stat().st_size,sha256=h)


def execute_encode(plan,source,note):
    out=OUT/'buckets'
    out.mkdir()
    result=[]
    final=hashlib.sha256()
    rows=0
    all_keys=0
    count_sources=Counter()
    for b in plan['buckets']:
        start=time.monotonic()
        j=b['bucket']
        dest=out/f'bucket={j:02d}'
        pending=out/f'bucket={j:02d}.pending'
        e=Encoder()
        hash_bucket=hashlib.sha256()
        all_bucket=set()
        for item in b['inputs']:
            og=set()
            for row in old_rows(item,source):
                k=key(row)
                require(k not in all_bucket and int(k[0].split(':')[-1])%64==j and k[2]=='202012'
                       and k[3]=='raw_exact','D107_UNIQUE_SCOPE_KEY')
                og.add(k)
                all_bucket.add(k)
                count_sources[k[1]]+=1
                raw=line(row)
                hash_bucket.update(raw)
                final.update(raw)
                e.add(row)
            require(len(og)==item['keys'] and keys_hash(og)==item['keys_sha256'],'D107_ORIGINAL_GROUP_KEYSET')
        require(len(e.rows)==len(all_bucket)==b['keys'],'D107_ALL_BUCKET_KEYS')
        write_tables(pending,e)
        fs={name:package_pin(pending/(name+'.parquet'),dest/(name+'.parquet')) for name in SCHEMAS}
        c=dict(version=VERSION,bucket=j,keys=b['keys'],typed_rows_sha256=hash_bucket.hexdigest(),
               key_sha256=keys_hash(all_bucket),files=fs,dictionary_rows={k:len(p.rows) for k,p in e.books.items()},
               seconds=time.monotonic()-start)
        write(pending/'commit.json',c)
        limit(OUT,plan)
        pending.rename(dest)
        note(dict(event='BUCKET_ENCODED',bucket=j,keys=len(all_bucket),rss=rss(),
                  candidate_bytes=sum(x['bytes'] for x in fs.values())))
        result.append(package_pin(dest/'commit.json',dest/'commit.json'))
        rows+=len(e.rows)
        all_keys+=len(all_bucket)
        del e
        if j%8==7 or j==0:
            print('D107_ENCODE_BUCKET',j,rows,rss(),flush=True)
    require(rows==all_keys==419580 and len(result)==64 and len(count_sources)==162
            and set(count_sources.values())=={2590},'D107_COMPLETE_SCOPE')
    require(len(source.seen)==320 and source.bytes==267750105,'D107_INPUT_IO')
    return dict(keys=rows,source_count=len(count_sources),by_source=dict(count_sources),buckets=result,
         typed_rows_sha256=final.hexdigest(),payload_bytes=stat_bytes(out),all_source_payloads_pinned=True)


def execute_verify(plan,source,note):
    e,_=control(OUT/'encode_result.json')
    selected=[p for cp in e['buckets'] for p in control(cp['path'],cp)[0]['files'].values()]
    encoded=Once(selected,note)
    gold_hash=hashlib.sha256()
    decoded_hash=hashlib.sha256()
    n=0
    states=Counter()
    used=Counter()
    for b,cp in zip(plan['buckets'],e['buckets'],strict=True):
        c,_=control(cp['path'],cp)
        j=b['bucket']
        dest=Path(cp['path']).parent
        d=Decoder(read_tables(dest,encoded.take))
        p=iter(d.rows())
        h=hashlib.sha256()
        decoded_keys=set()
        for item in b['inputs']:
            local=0
            for raw in old_rows(item,source):
                out=next(p)
                x,y=line(raw),line(out)
                require(x==y,'D107_FULL_FIELD_TYPED_MISMATCH:'+str(key(raw)))
                gold_hash.update(x)
                decoded_hash.update(y)
                h.update(y)
                decoded_keys.add(key(out))
                states[out['state']]+=1
                n+=1
                local+=1
            require(local==item['keys'],'D107_ORIGINAL_ROUNDTRIP_FILE_KEYS')
        require(next(p,None) is None and len(decoded_keys)==b['keys']==c['keys']
                and h.hexdigest()==c['typed_rows_sha256'] and keys_hash(decoded_keys)==c['key_sha256'],
                'D107_BUCKET_ROUNDTRIP')
        used.update({name:sum(len(x['ids']) for x in d.tables[name]) for name in ('leaf_paths','version_paths')})
        note(dict(event='BUCKET_ROUNDTRIP',bucket=j,keys=len(decoded_keys),rss=rss(),digest=h.hexdigest()))
        del d
        limit(OUT,plan)
        if j%8==7 or j==0:
            print('D107_ROUNDTRIP_BUCKET',j,n,rss(),flush=True)
    require(n==e['keys']==419580 and gold_hash.hexdigest()==decoded_hash.hexdigest()==e['typed_rows_sha256'],
            'D107_FULL_ROUNDTRIP_SCOPE')
    require(len(source.seen)==320 and source.bytes==267750105 and len(encoded.seen)==len(selected)==64*7,
            'D107_ROUNDTRIP_ONCE_IO')
    return dict(keys=n,reference_typed_sha256=gold_hash.hexdigest(),decoded_typed_sha256=decoded_hash.hexdigest(),
                checked_all_fields=True,new_table_files_read_once=len(encoded.seen),encoded_bytes_read=encoded.bytes,
                states=dict(states),interned_path_occurrence_slots=dict(used),mismatches=0)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('mode',choices=('encode','verify'))
    p.add_argument('--manifest-sha256',required=True)
    arg=p.parse_args()
    plan,m=inputs(arg.manifest_sha256)
    start=time.monotonic()
    if arg.mode=='encode':
        require(shutil.disk_usage(H).free>=plan['authority']['disk_reserve_bytes']+plan['authority']['output_cap_bytes'],
                'D107_DISK_PREFLIGHT')
        OUT.mkdir()
    elif not (OUT/'encode_result.json').is_file():
        raise ValueError('D107_ENCODE_STAGE_NOT_COMMITTED')
    ledger=OUT/(arg.mode+'_ledger.jsonl')
    with ledger.open('xb') as log:
        def note(e):
            log.write(line(e))
            log.flush()
        old=Once([i['input'] for b in plan['buckets'] for i in b['inputs']],note)
        print('D107_STAGE_START',arg.mode,os.getpid(),flush=True)
        note(dict(event='START',mode=arg.mode,pid=os.getpid(),code_manifest=m,release=plan['release'],
                  at=datetime.now(timezone.utc).isoformat()))
        try:
            f=execute_encode if arg.mode=='encode' else execute_verify
            rs=f(plan,old,note)
            size=limit(OUT,plan)
            rs.update(status='D107_'+arg.mode.upper()+'_PASS',pid=os.getpid(),elapsed_seconds=time.monotonic()-start,
                    old_payload_pass=arg.mode,old_payload_files=len(old.seen),old_payload_bytes=old.bytes,
                    output_bytes_so_far=size,peak_rss_bytes=rss(),actual_threads=[pa.cpu_count(),pa.io_thread_count()],
                    prepared_709_body_reads=0,original_table_body_reads=0,formula_calls=0,effects=0)
            write(OUT/(arg.mode+'_result.json'),rs)
            note(dict(event='COMPLETE',keys=rs['keys']))
            print('D107_COMPLETE',arg.mode,rs['keys'],old.bytes,rss(),flush=True)
        except BaseException as exc:
            note(dict(event='FAILED',reason=repr(exc),old_opened=len(old.seen),old_returned_bytes=old.bytes,rss=rss()))
            raise


if __name__=='__main__':
    main()
