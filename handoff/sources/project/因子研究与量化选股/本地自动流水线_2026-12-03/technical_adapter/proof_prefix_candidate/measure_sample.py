"""Measure exact C140 evidence substitution on its eight previously accepted artifacts."""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from time import perf_counter
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

from prefix_codec import VERSION,decode,encode,evidence_sha,need,wire

HERE=Path(__file__).resolve().parent
PIPELINE=HERE.parents[1]
PROJECT=PIPELINE.parent
CODE=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_技术265列式有界对照入口_v140'
SOURCE=CODE/'real_codec_compare_eight_v1'
READY_SHA='f7224d3625120659b123a25243ea15907df8f91ba1908b65d7f30dc8de68354a'
CODE_SHA='b57d84579b85fb7cbdcaaecdcd45417829256021f8ff99f61e13f7d32822e30e'


def blob(path,checksum):
    data=path.read_bytes()
    need(sha256(data).hexdigest()==checksum,'PINNED_SOURCE_CHANGED')
    return data


def main(out):
    need(out.parent==HERE and out.resolve()==out,'OWNED_SAMPLE_FOLDER')
    previous=json.loads(blob(SOURCE/'READY.json',READY_SHA))
    need(previous['keys']==7584 and len(previous['native_partitions'])==8 and previous['effects'] is False,
         'EXACT_ACCEPTED_C140_SAMPLE')
    codec=ModuleType('c140_frozen_codec')
    codec.__file__=str(CODE/'codec.py')
    exec(compile(blob(CODE/'codec.py',CODE_SHA),codec.__file__,'exec'),vars(codec))
    out.mkdir()
    start=perf_counter()
    sizes=Counter()
    stats=Counter()
    members=[]
    for n in previous['native_partitions']:
        scope=out/str(n['native'])
        scope.mkdir()
        window=codec.Window(codec.table_from_pin(n['window'],'window',16<<20))
        original=[]
        partitions=[]
        for p in n['commits']:
            f=p['pin']
            path=Path(f['path'])
            need(path.is_relative_to(SOURCE) and path.stat().st_size==f['bytes'],'EXACT_EXISTING_COMMIT_SCOPE')
            commit=json.loads(blob(path,f['sha256']))
            need(commit['canonical']==p['canonical'] and commit['keys']==p['keys']
                 and commit['window']==n['window'],'ORIGINAL_CANONICAL_PIN')
            tables=codec.read_partition(commit['tables'],16<<20,resident=window.arrow_bytes)
            sizes['original_evidence_parquet']+=commit['tables']['evidence']['bytes']
            original.append(tables.pop('evidence')['wire'].to_pylist())
            partitions.append((commit,tables,p['year']))
        ah=evidence_sha(original)
        a,b,st=encode(original)
        stats.update(st)
        r=codec.write_parquet(scope/'evidence_rows.parquet',a)
        d=codec.write_parquet(scope/'history_books.parquet',b)
        sizes['candidate_rows_parquet']+=r['bytes']
        sizes['candidate_books_parquet']+=d['bytes']
        rebuilt=decode(*(pq.read_table(pa.BufferReader(blob(Path(x['path']),x['sha256'])),use_threads=False)
                         for x in (r,d)),[len(x) for x in original],ah)
        need(rebuilt==original,'EVIDENCE_WIRE_BYTE_FOR_BYTE')
        count=0
        hashes=[]
        for (commit,tables,year), recs in zip(partitions,rebuilt,strict=True):
            tables['evidence']=codec.pack('evidence',[dict(wire=x) for x in recs])
            h=sha256()
            keys=0
            for row in codec.decode(tables,window):
                need(row['native_security_id']==n['native'] and row['period_id'][:4]==year,'EXACT_NATIVE_YEAR')
                h.update(codec.fiscal.line(row))
                keys+=1
            need(keys==commit['keys'] and h.hexdigest()==commit['canonical'],'ALL_ORIGINAL_CANONICAL_RESULT_BYTES')
            hashes.append(dict(year=year,keys=keys,sha256=h.hexdigest()))
            count+=keys
        need(count==n['keys']==948,'ACCEPTED_NATIVE_KEY_COUNT')
        members.append(dict(native=n['native'],evidence_sha256=ah,part_sizes=[len(x) for x in original],
                            parquet=[r,d],canonical=hashes,
                            parents=[p['pin'] for p in n['commits']],window=n['window']))
    need(sum(r['keys'] for n in members for r in n['canonical'])==7584,'EXACT_TOTAL_READBACK')
    manifest=out/'PREFIX_MANIFEST.json'
    with manifest.open('xb') as f:
        f.write(wire(dict(version=VERSION,natives=members,base_ready_sha256=READY_SHA))+b'\n')
    sizes['candidate_manifest']=manifest.stat().st_size
    original_bytes=sum(p.stat().st_size for p in SOURCE.rglob('*') if p.is_file())
    candidate_evidence=sum(v for k,v in sizes.items() if k.startswith('candidate_'))
    result=dict(pid=os.getpid(),keys=7584,natives=8,partitions=12,success=True,
                original_whole_bytes=original_bytes,measured=dict(sizes),
                candidate_evidence_including_manifest=candidate_evidence,
                equivalent_with_unchanged_tables_bytes=original_bytes-sizes['original_evidence_parquet']+candidate_evidence,
                stats=dict(stats),wall_seconds=perf_counter()-start,
                peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                quotes_read=0,formula_calls=0,effects=False)
    with (out/'result.json').open('xb') as f:
        f.write(wire(result)+b'\n')
    print(json.dumps(result,sort_keys=True),flush=True)


if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('out',type=Path)
    main(cli.parse_args().out)
