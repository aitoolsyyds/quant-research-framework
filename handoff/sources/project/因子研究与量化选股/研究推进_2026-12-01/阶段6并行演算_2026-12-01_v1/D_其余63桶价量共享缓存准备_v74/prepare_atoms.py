"""Prepare D67 data atoms only from the accepted D74 owned cache."""
import argparse
import csv
import gzip
import io
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
import shutil
import sys
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq

from build_plan import H, CAPS, write
from prepare_bucket import CACHE_STATUS, FULL_SCHEMA, PREPARED_CONTRACT, checked_release, need, read_pin, settings

ATOM_CAP = 32*2**20


def inline_module(name,pin):
    module = ModuleType(name)
    module.__file__ = pin['path']
    sys.modules[name] = module
    exec(compile(read_pin(pin),pin['path'],'exec'),vars(module))
    return module


def with_market(plan):
    # D67 imports its pure supply module by a short name. Keep the ambient binding intact.
    old = sys.modules.get('supply')
    try:
        inline_module('supply',plan['d67_supply_code'])
        return inline_module('_d74_d67_market',plan['d67_market_code'])
    finally:
        if old is None:
            sys.modules.pop('supply',None)
        else:
            sys.modules['supply']=old


def cache_blocks(pins, d67, ledger, owner, cap):
    columns = list(d67.CACHE_COLUMNS)
    renames = {'native_security_id':'permaticker','assumed_available_at':'available_at',
               'carrier_physical_ordinal':'typed_bucket_physical_ordinal'}
    used=0
    seen=set()
    for pin in pins:
        path=Path(pin['path'])
        need(path.parent==owner and path not in seen and used+pin['bytes']<=cap,'OWNED_PREPARED_PART_ONLY')
        seen.add(path)
        raw=read_pin(pin)
        ledger.append(dict(pin,category='owned_cache_payload'))
        used+=len(raw)
        t=pq.read_table(pa.BufferReader(raw),columns=columns,use_threads=False)
        need(len(t)==pin['rows'] and t['published_at'].null_count==t['available_at'].null_count==len(t),
             'PREPARED_ACTUAL_CLOCKS')
        t=t.drop(['published_at','available_at'])
        yield t.rename_columns([renames.get(c,c) for c in t.column_names])


def pool(node, bucket, geometry, idx, complete):
    group=geometry['buckets'][str(bucket)]
    observed=idx['observations']
    extra=idx['provider_only_observations']
    canonical=set(group['candidate_ids'])
    all_indices=set(map(int,observed))|set(map(int,extra))
    need(not(set(observed)&set(extra)) and set(map(int,observed))<=canonical
         and not(set(map(int,extra))&canonical) and all(n%64==bucket for n in all_indices)
         and set(map(int,observed))|set(complete['natives_without_observations'])==canonical,
         'EXACT_CANONICAL_PLUS_PROVIDER_DOMAIN')
    bounds=[(date.fromisoformat(s),date.fromisoformat(e),set(ids)) for s,e,ids in group['daily_bounds']]
    need(all(ids<=canonical for _,_,ids in bounds) and set(group['monthly_reference_union'])<=canonical,
         'GEOMETRY_TARGET_REFERENCE_SEPARATION')
    score=int(max(datetime.fromisoformat(a['score_at']) for a in node['anchors'].values()).timestamp())*10**9
    return canonical|set(map(int,extra)),set(group['monthly_reference_union']),bounds,score


def execute(args):
    ticket,release,_,plan=checked_release(args.release,args.release_sha256,'D74_EXACT_ONE_BUCKET_D67_ATOMS_RELEASED')
    bucket=args.bucket
    need(bucket!=8 and str(bucket) in plan['buckets'],'BUCKET08_REUSE_ACCEPTED_D70_ATOMS')
    owned=H/plan['buckets'][str(bucket)]['output_child']
    required=owned/'INPUT_DATA_MANIFEST.json'
    output=H/f'bucket_{bucket:02d}_atoms_v1'
    need(ticket['bucket']==bucket and ticket['output_child']==output.name and ticket['geometry']==plan['d67_geometry']
         and ticket['output_cap']==ATOM_CAP and ticket['original_source_read_bytes']==0
         and ticket['cache_payload_cap']<=CAPS['output_bytes']
         and Path(ticket['prepared_manifest']['path'])==required,'EXACT_OWNED_ATOMS_RELEASE')
    need(shutil.disk_usage(H).free>=CAPS['disk_reserve_bytes']+ATOM_CAP and not output.exists()
         and not output.is_symlink(),'ATOMS_DISK_OR_ALREADY_STARTED')
    manifest=json.loads(read_pin(ticket['prepared_manifest']))
    need(manifest['status']==CACHE_STATUS and manifest['schema']==FULL_SCHEMA and manifest['contract']==PREPARED_CONTRACT,
         'PREPARED_ISSUES_OR_SCHEMA')
    complete=json.loads(read_pin(manifest['input_complete']))
    need(complete['run_id']==manifest['run_id'] and complete['status']==CACHE_STATUS,'PREPARED_RUN_ID')
    pins=[x['facts'] for x in complete['source_groups']]
    need(sum(p['bytes'] for p in pins)==ticket['cache_payload_cap'],'EXACT_PREPARED_CACHE_SIZE')
    controls={Path(p['path']).name:p for p in complete['controls']}
    index=json.loads(read_pin(controls['native_index.json']))
    need(index['run_id']==complete['run_id'] and not index['blocking_input_issues'],'PREPARED_INDEX')
    d67_spec=json.loads(read_pin(plan['d67_readset']))
    geo=json.loads(read_pin(plan['d67_geometry']))
    need(geo['origin']=='REAL' and geo['roster_sha256']==d67_spec['roster']['sha256']
         and geo['nodes_sha256']==d67_spec['pins']['nodes']['sha256'],'EXACT_D66_GEOMETRY')
    node=json.loads(read_pin(d67_spec['pins']['nodes']))
    use,month,bounds,score=pool(node,bucket,geo,index,complete)
    raw_calendar=read_pin(plan['calendar'])
    calendar=list(csv.DictReader(io.StringIO(gzip.decompress(raw_calendar).decode())))
    d67=with_market(plan)
    projection=inline_module('_d74_v16_inputs',d67_spec['public_code_pins']['input_kernel.py'])
    ledger=[]
    output.mkdir()
    report=dict(status='FAILED_RETAINED_UNLESS_COMPLETED',pid=os.getpid(),bucket=bucket,
                release=release,cache=ticket['prepared_manifest'],source_opens=0,formula_calls=0)
    try:
        report.update(d67.prepare_tapes(cache_blocks(pins,d67,ledger,owned/'parts',ticket['cache_payload_cap']),
                       projection,calendar,score,use,month,bounds,output))
        report['monthly_reference_by_anchor']={a:len(v) for a,v in geo['buckets'][str(bucket)]['monthly_reference_by_anchor'].items()}
        report['provider_only_native_count_preserved_for_market']=len(index['provider_only_observations'])
        report['status']='D74_CACHE_ONLY_ATOMS_PREPARED_WAIT_INDEPENDENT_QA'
    except BaseException as e:
        report['error']=repr(e)
        raise
    finally:
        report['prepared_reads']=ledger
        report['rss_bytes']=d67.rss()
        report['closed_at']=datetime.now(timezone.utc).isoformat()
        write(output/'receipt.json',report)
    print(json.dumps(dict(stage=report['status'],pid=os.getpid(),bucket=bucket,body_read=0,
                          prepared_bytes=sum(x['bytes'] for x in ledger))),flush=True)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket',type=int,required=True)
    ap.add_argument('--release',type=Path,required=True)
    ap.add_argument('--release-sha256',required=True)
    settings()
    execute(ap.parse_args())


if __name__=='__main__':
    main()
