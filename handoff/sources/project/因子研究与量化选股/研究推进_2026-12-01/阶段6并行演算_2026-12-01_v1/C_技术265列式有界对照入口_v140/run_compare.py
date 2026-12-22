"""Convert only separately approved C133 artifacts, one native at a time."""
import argparse
from collections import Counter
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import resource
import shutil
import sys
import time

import pyarrow as pa
from codec import KEY, Window, fiscal, identity, need, publish_year, table_from_pin, window, write_parquet

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
READSET=NUM/'C_技术265列式可逆存储公开候选_v139/candidate_readset.json'
READSET_SHA='56d57f59f2c7030adbf40fbf337a8892b1f6e7f22ee1d37f2c9edf585780f265'
CATALOG=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'
CATALOG_SHA='2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0'


def read_exact(ref, cap):
    p=Path(ref['path'])
    need(p.is_absolute() and p.resolve()==p and p.stat().st_size==ref['bytes'] and 0<ref['bytes']<=cap,
         'PIN_PATH_SIZE_OR_CAP')
    with p.open('rb') as f:
        blob=f.read(ref['bytes']+1)
    need(len(blob)==ref['bytes'] and sha256(blob).hexdigest()==ref['sha256'],'EXACT_BYTES '+p.name)
    return blob


def trusted(path, digest):
    ref=dict(path=str(path),bytes=path.stat().st_size,sha256=digest)
    return ref,json.loads(read_exact(ref,16<<20))


def storage_bytes(path):
    return sum(f.stat().st_size for f in path.rglob('*') if f.is_file())


def peak_rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def atomic(path,obj):
    draft=path.with_suffix('.pending')
    with draft.open('xb') as f:
        f.write(fiscal.line(obj))
        f.flush()
        os.fsync(f.fileno())
    os.link(draft,path)
    draft.unlink()


def unpack_gzip(coded, cap, rss_cap):
    with gzip.GzipFile(fileobj=io.BytesIO(coded)) as g:
        plain=g.read(cap+1)
    need(len(plain)<=cap,'C127_COMPACT_INFLATE_CAP')
    # Conservative admission for the JSON tree in addition to immutable bytes.
    # CPython/Arrow live RSS is checked at the allocation boundaries as well.
    delimiters=sum(plain.count(x) for x in (b',',b'[',b'{',b':'))
    allowance=len(plain)*3+delimiters*120
    need(peak_rss()+allowance<=rss_cap,'C127_COMPACT_JSON_ADMISSION')
    item=json.loads(plain)
    need(item['codec']=='C125_ORDERED_ATOM_RUNS_V1' and type(item['atoms']) is type(item['rows']) is list,
         'EXACT_ORIGINAL_CODEC')
    need(all(type(x) is str for x in item['atoms']) and len(set(item['atoms']))==len(item['atoms']),
         'EXACT_ORIGINAL_NATIVE_ATOMS')
    return item,len(plain)


def expanded(item, year=None):
    atoms=item['atoms']
    for compact in item['rows']:
        row=dict(compact)
        if year is not None and row['period_id'][:4]!=year:
            continue
        out=[]
        for start,width in row['dependency_locators']:
            need(type(start) is type(width) is int and 0<=start<start+width<=len(atoms),'ORIGINAL_SPAN_BOUNDS')
            out.extend(atoms[start:start+width])
        row['dependency_locators']=out
        yield row


def original_digests(item, ticket, component_grid):
    ref=ticket['ref']
    sid=f"SHARADAR:{ticket['native']}"
    expected=sorted((d,sid,s,c) for d in ticket['full_fixed_dates'] for s,c in component_grid)
    whole=sha256()
    by_year={}
    actual=[]
    for row in expanded(item):
        key=tuple(row[x] for x in KEY)
        need(row['native_security_id']==ticket['native'] and row['origin']=='REAL' and row['security_id']==sid,
             'ORIGINAL_FIXED_NATIVE_IDENTITY')
        actual.append(key)
        line=fiscal.line(row)
        whole.update(line)
        by_year.setdefault(key[0][:4],sha256()).update(line)
    need(actual==expected and len(actual)==ref['keys'] and whole.hexdigest()==ref['canonical_sha256'],
         'EXACT_ORIGINAL_KEYSET_ORDER_AND_WIRE')
    return {yr:acc.hexdigest() for yr,acc in by_year.items()}


def convert_native(out, item, ticket, component_grid, caps, events):
    sid=f"SHARADAR:{ticket['native']}"
    ref=ticket['ref']
    directory=out/f"bucket_{ticket['bucket']}_native_{ticket['native']}"
    start=time.monotonic()

    def meter(event):
        peak=peak_rss()
        nbytes=storage_bytes(out)
        free=shutil.disk_usage(out).free
        events.append(dict(stage=event,native=ticket['native'],seconds_since_native_start=time.monotonic()-start,
                  peak_rss=peak,output_bytes=nbytes,free_bytes=free,arrow_allocated=pa.total_allocated_bytes()))
        need(peak<=caps['peak_rss'] and nbytes<=caps['output_bytes'] and free>=caps['reserve'],'COMPARE_RESOURCE_CAP')

    meter('old_compact_pack_resident')
    exact=original_digests(item,ticket,component_grid)
    meter('old_complete_wire_validated')
    directory.mkdir()
    coords=window({sid:item['atoms']})
    win=write_parquet(directory/'shared_window.parquet',coords)
    del coords
    meter('shared_window_written')
    locators=Window(table_from_pin(win,'window',caps['output_bytes']))
    meter('one_native_window_resident')
    commits=[]
    for y,digest in exact.items():
        left=caps['output_bytes']-storage_bytes(out)
        need(left>0,'YEAR_OUTPUT_REMAINING')
        part=publish_year(directory/y,y,expanded(item,y),win,ref,left,locators=locators,
                          expected_canonical=digest,observe=meter)
        commits.append(dict(pin=identity(directory/y/'COMMIT.json'),year=y,keys=part['keys'],canonical=part['canonical']))
        meter('year_published')
    need(sum(p['keys'] for p in commits)==ref['keys'],'ANNUAL_PARTITIONS_COVER_NATIVE')
    return dict(native=ticket['native'],bucket=ticket['bucket'],window=win,commits=commits,keys=ref['keys'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',required=True,type=Path)
    parser.add_argument('--release-sha256',required=True)
    args=parser.parse_args()
    need(args.release.is_absolute() and args.release.resolve()==args.release and args.release.parent==CTL,
         'CONTROLLER_EXACT_RELEASE_PATH')
    release,adopted=trusted(args.release,args.release_sha256)
    candidate,scope=trusted(READSET,READSET_SHA)
    need(adopted['status']=='ROOT_RELEASED_C140_CODEC_COMPARE_ONLY' and adopted['candidate_readset']==candidate
         and adopted['effects'] is False and adopted['formula_calls']==0 and adopted['caps']==scope['caps'],
         'EXACT_NONFORMULA_SCOPE')
    code,item=trusted(HERE/'CODE_READY.json',adopted['code_ready']['sha256'])
    need(code==adopted['code_ready'] and item['proposed_readset']==candidate,'EXACT_REVIEWED_CODEC_EXECUTABLE')
    need(Path(item['manifest']['path'])==HERE/'delivery_manifest.json','EXACT_CODE_MANIFEST_PATH')
    manifest=json.loads(read_exact(item['manifest'],16<<20))
    control_bytes=sum(r['bytes'] for r in (release,candidate,code,item['manifest']))
    for n in ('run_compare.py','codec.py'):
        need(Path(manifest['members'][n]['path'])==HERE/n,'EXACT_EXECUTABLE_PATH')
        read_exact(manifest['members'][n],16<<20)
        control_bytes+=manifest['members'][n]['bytes']
    catalog_ref,catalog=trusted(CATALOG,CATALOG_SHA)
    control_bytes+=catalog_ref['bytes']
    need(adopted['catalog']==catalog_ref and control_bytes<=scope['caps']['control_bytes'],
         'EXACT_COMPONENT_CATALOG_AND_CONTROL_CAP')
    component_grid=[(s['source_id'],c) for s in catalog['sources'] for c in s['components']]
    need(len(set(component_grid))==len(component_grid)==316,'FROZEN_316_COMPONENT_GRID')
    out=Path(adopted['out'])
    cap=adopted['caps']
    need(out.is_absolute() and out.resolve()==out and out.parent==HERE and not out.exists() and
         shutil.disk_usage(HERE).free>=cap['reserve']+cap['output_bytes'],'EXCLUSIVE_OUTPUT_AND_RESERVE')
    refs=scope['exact_gzip_body_reads_once']
    need(len(refs)==len({r['ref']['path'] for r in refs})==8 and
         sum(r['ref']['bytes'] for r in refs)==cap['input_gzip_once_bytes']==8326890,
         'EXACT_EIGHT_OWNED_REFERENCE_PAYLOADS')
    pa.set_io_thread_count(cap['threads'])
    pa.set_cpu_count(cap['threads'])
    out.mkdir()
    events, ledger, results=[],[],[]
    print(f'C140_START pid={os.getpid()}',flush=True)
    try:
        for ticket in refs:
            ref=ticket['ref']
            entry=dict(path=ref['path'],requested=ref['bytes'],verified=False,native=ticket['native'])
            ledger.append(entry)
            begin=time.monotonic()
            body=read_exact(ref,cap['input_gzip_once_bytes'])
            entry.update(verified=True,returned=len(body),read_hash_seconds=time.monotonic()-begin)
            begin=time.monotonic()
            original,inflated=unpack_gzip(body,cap['decompressed_old_gzip_per_file'],cap['peak_rss'])
            del body
            entry.update(inflated_bytes=inflated,unpack_seconds=time.monotonic()-begin)
            results.append(convert_native(out,original,ticket,component_grid,cap,events))
            del original
            print(f"C140_NATIVE {ticket['native']} keys={ref['keys']}",flush=True)
        count=sum(r['keys'] for r in results)
        need(count==scope['expected_exact_keys']==7584,'EXACT_COMPARE_KEYS')
        ready=dict(status='CODEC_COMPLETE_PENDING_INDEPENDENT_QA',pid=os.getpid(),release=release,keys=count,
             native_partitions=results,reads=ledger,stages=events,peak_rss=peak_rss(),effects=False,
             actual_price_calls=0,formula_calls=0,control_bytes=control_bytes)
        need(storage_bytes(out)+len(fiscal.line(ready))<=cap['output_bytes'],'FINAL_REPORT_OUTPUT_CAP')
        atomic(out/'READY.json',ready)
    except BaseException as error:
        atomic(out/'FAILURE.json',dict(error=repr(error),pid=os.getpid(),results=results,reads=ledger,
                  stages=events,automatic_retry=False,effects=False))
        raise


if __name__=='__main__':
    main()
