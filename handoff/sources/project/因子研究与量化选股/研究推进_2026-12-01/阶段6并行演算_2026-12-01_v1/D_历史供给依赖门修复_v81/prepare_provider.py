"""Future exact prepared-input loader. No formulas or old result vectors."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import shutil
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from history_provider import HistoryProvider,NodeRoster,components,require

H=Path(__file__).resolve().parent
D79=H.parent/'D_历史69节点真实供给接入_v79'
CTL=H.parent.parents[1]/'中控/新中控接手_2026-12-01'
STATUS='D81_EXACT_PREPARED_HISTORY_PROVIDER_RECOVERY_RELEASED'
BASE_SHA='be3dded5ccbb8cc057b48f7ec3f85e2d1b1d9be3fad1b171182f359e5b893c04'
D66_STATUS='ACCEPTED_D66_INPUT_STRUCTURE_AND_EIGHT_ANCHOR_QUALIFICATION_CENSUSES'
D73_STATUS='D73_ALL177_PREPARED_ARY_TAPES_INDEPENDENT_STRUCTURE_ALIGNMENT_QUALITY_ACCEPTED'
CAPS=dict(prepared_bytes=39140529,control_bytes=16<<20,output_bytes=16<<20,rss_bytes=2<<30,threads=2,disk_reserve_bytes=8<<30)


def base_members():
    raw=(D79/'delivery_manifest.json').read_bytes()
    if hashlib.sha256(raw).hexdigest()!=BASE_SHA:
        raise ValueError('FROZEN_D79_CODE_DEPENDENCY')
    return json.loads(raw)['members']




def digest(b):
    return hashlib.sha256(b).hexdigest()


def stat(p):
    s=p.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def rss():
    x=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return x if os.uname().sysname=='Darwin' else x*1024


def event(log,j):
    if log is not None:
        log.write(json.dumps(j,ensure_ascii=False,separators=(',',':'))+'\n')
        log.flush()


class BoundReader:
    """Shared buffers for public code only, never for the released prepared payload."""
    def __init__(self,caps,log=None):
        self.caps=caps
        self.log=log
        self.total=0
        self.control=0
        self.seen=set()
        self.public={}

    def read(self,pin,prepared=False):
        p=Path(pin['path'])
        if not prepared and p in self.public:
            b=self.public[p]
            require(len(b)==pin['bytes'] and digest(b)==pin['sha256'],'REUSED_CONTROL_PIN')
            return b
        s=stat(p)
        amount=s[2]
        require(p.resolve()==p and amount==pin['bytes'] and ('stat' not in pin or s==pin['stat'])
                and ('mtime_ns' not in pin or s[3]==pin['mtime_ns']),'PREPARED_STAT_OR_PIN')
        if prepared:
            require(p not in self.seen and self.total+amount<=self.caps['prepared_bytes'],'EXACT_PREPARED_ONCE_AND_CAP')
            self.seen.add(p)
        else:
            require(self.control+amount<=self.caps['control_bytes'],'CONTROL_CAP')
        event(self.log,dict(status='READ_STARTED',path=str(p),role='prepared' if prepared else 'control',
                            before=s,expected_bytes=amount))
        with p.open('rb') as f:
            b=f.read(amount+1)
        if prepared:
            self.total+=len(b)
        else:
            self.control+=len(b)
        now=stat(p)
        sha=digest(b)
        event(self.log,dict(status='READ_RETURNED',path=str(p),actual_bytes=len(b),sha256=sha,after=now))
        require(s==now and len(b)==amount and sha==pin['sha256'],'PREPARED_READ_OR_CONTENT_PIN')
        if not prepared:
            self.public[p]=b
        return b


def ordered_parts(plan):
    return list(plan['ordered_tape_parts'].items())


def check_adopted_dependencies(plan,reader):
    roster=json.loads(reader.read(plan['D66_acceptance']))
    tapes=json.loads(reader.read(plan['D73_acceptance']))
    require(roster.get('status')==D66_STATUS and tapes.get('status')==D73_STATUS,
            'ADOPTED_PREPARED_DEPENDENCIES')
    witnesses=roster.get('independent_A66_census_comparisons')
    require(roster.get('dates')==109 and roster.get('candidate_slots')==2294668
            and roster.get('all_state_reason_count_checks') is True
            and isinstance(witnesses,list) and len(witnesses)==8
            and roster.get('all109_independent_rule_reimplementation') is False
            and roster.get('factor39_values_released') is False and roster.get('efficacy') is False,
            'D66_ACCEPTANCE_SCOPE')
    require(tapes.get('parts')==177 and tapes.get('tapes')==531 and tapes.get('retained_unique_ordinals')==180986
            and tapes.get('encoded_prepared_tapes_read_bytes')==14543851
            and tapes.get('per_field_parse_null_alignment') is True
            and tapes.get('historical69_node_pool_identity_asof_complete') is False
            and tapes.get('factor_values_computed') is False and tapes.get('efficacy') is False,
            'D73_ACCEPTANCE_SCOPE')
    return roster,tapes


def collect(plan,reader,out=None):
    scope=[plan['roster'],*plan['references'],
           *(p for _,r in ordered_parts(plan) for p in r['tapes'].values())]
    require(len(scope)==len({p['path'] for p in scope})==535
            and sum(p['bytes'] for p in scope)==plan['caps']['prepared_bytes'],'EXACT_PREPARED_535_STABLE_SCOPE')
    c=components(plan,reader.read)
    pinned_index=json.loads(reader.read(plan['D66_index']))
    check_adopted_dependencies(plan,reader)
    refs={Path(p['path']).name:p for p in plan['references']}
    days,times=c.d57.calendar(reader.read(refs['XNAS_alias_schedule_1971_2026.csv.gz'],True))
    with np.load(io.BytesIO(reader.read(plan['roster'],True)),allow_pickle=False) as data:
        raw={k:data[k] for k in ('native','master_line','date','state','reason','exchange_line','sic_line','life_line')}
    roster=NodeRoster(plan['nodes'],raw,pinned_index,(days,times),'REAL')
    del raw
    targets=set(roster.positions)
    routes,master=c.d55.identity(reader.read(refs['security_master_native.csv'],True),targets)
    by_alias={}
    for sid,record in routes.items():
        for ticker in record['tickers']:
            by_alias.setdefault(ticker,set()).add(sid)
    notices=c.d55.notice_candidates(reader.read(refs['financial_nonreliance_notices.csv'],True),targets,by_alias)
    identity_claim_conflicts=0
    for sid,i in roster.positions.items():
        line=int(roster.master[i])
        direct=master[sid]['master_rows']
        if line>0 and direct and not any(r['csv_record_number']==line for r in direct):
            # Preserve alias diagnostics; this conflicting ID cannot certify a direct row.
            master[sid]=dict(master[sid],master_rows=[])
            identity_claim_conflicts+=1
    provider=HistoryProvider(c,roster,(days,times),master,routes,notices['selected'])
    provider.bind_counts['D66_D55_MASTER_LINE_DISAGREEMENTS']=identity_claim_conflicts
    for i,(pid,rec) in enumerate(ordered_parts(plan)):
        table=tuple(pq.read_table(pa.BufferReader(reader.read(rec['tapes'][kind],True)),use_threads=False)
                    for kind in ('facts','quality','keys'))
        require(all(len(t)==rec['rows'] for t in table),'D73_RETAINED_TAPE_COUNT')
        provider.append_tape(pid,table,*rec['ordinal_range'])
        require(rss()<=plan['caps']['rss_bytes'],'RSS_CAP_AFTER_TAPE')
        event(out,dict(status='TAPE_PART_BOUND',part=pid,rows=rec['rows'],tape_part_index=i,rss_bytes=rss()))
    require(len(reader.seen)==535 and reader.total==plan['caps']['prepared_bytes']
            and len(provider.ordinal_part)==180986,'COMPLETE_ONE_PASS_CAPTURE')
    return provider


def node_summary(provider,key):
    n=provider.roster.nodes[key]
    candidates=provider.roster.members(key)
    counts={}
    for sid in candidates:
        rp,st=provider.carrier_period(key,sid)
        counts[st]=counts.get(st,0)+1
    return dict(node=n['node'],qualification_counts=n['counts'],fields=sorted(n['fields']),
                case_counts=counts,formula_calls=0,use='input-readiness carrier candidates only')


def signed_release(path,sha):
    require(path.parent==CTL and path.resolve()==path and path.stat().st_size<=65536,'EXACT_CONTROLLER_INPUT_ONLY_RECEIPT')
    b=path.read_bytes()
    require(digest(b)==sha,'EXACT_RELEASE_BYTES')
    r=json.loads(b)
    require(r['status']==STATUS and r['effect_authorized'] is False,'EXACT_D81_SCOPE_STATUS')
    body=(H/'delivery_manifest.json').read_bytes()
    require(digest(body)==r['delivery_manifest_sha256'],'EXACT_D81_CODE_MANIFEST')
    manifest=json.loads(body)
    frame=base_members()['provider_plan.json']
    require(manifest['frozen_D79_plan']==frame and r['provider_plan_sha256']==frame['sha256'],'EXACT_D81_READSET_PIN')
    verify=BoundReader(CAPS)
    for name in ('history_provider.py','prepare_provider.py'):
        verify.read(manifest['members'][name])
    plan=json.loads(verify.read(frame))
    require(plan['caps']==r['caps']==CAPS and r['node_count']==69 and r['prepared_read_count']==535
            and r['source_body_or_footer_bytes']==0,'EXACT_SIGNED_D81_BUDGET')
    return plan,verify,manifest


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--release-sha256',required=True)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    plan,reader,_=signed_release(a.release,a.release_sha256)
    caps=plan['caps']
    out=a.out
    require(out.resolve()==out and out.parent==H and not out.exists() and not out.is_symlink()
            and shutil.disk_usage(H).free>=caps['disk_reserve_bytes']+caps['output_bytes'],'OWNED_EXCLUSIVE_OUTPUT_OR_RESERVE')
    pa.set_cpu_count(caps['threads'])
    pa.set_io_thread_count(caps['threads'])
    out.mkdir()
    st=time.monotonic()
    with (out/'read_ledger.jsonl').open('x') as log:
        reader.log=log
        event(log,dict(status='STARTED_D81_INPUT_ONLY',pid=os.getpid(),release=str(a.release),sha256=a.release_sha256))
        print('STARTED_D81_INPUT_ONLY',os.getpid(),flush=True)
        try:
            provider=collect(plan,reader,log)
            summaries=[node_summary(provider,key) for key in provider.roster.nodes]
            require(len(summaries)==69 and rss()<=caps['rss_bytes'],'COMPLETE_NODES_AND_RSS')
            result=dict(status='D81_REAL_INPUT_SUPPLY_PREPARED_PENDING_INDEPENDENT_QA',pid=os.getpid(),
                        nodes=summaries,counts=provider.bind_counts,prepared_reads=reader.total,
                        prepared_open_count=len(reader.seen),meta_control_reads=reader.control,peak_rss=rss(),
                        elapsed=time.monotonic()-st,original_source_reads=0,factor_label_effect_calls=0,
                        source_null_absence_proof_count=len(provider.coverage))
            raw=json.dumps(result,ensure_ascii=False,indent=2).encode()+b'\n'
            require((out/'read_ledger.jsonl').stat().st_size+len(raw)<=caps['output_bytes'],'D81_OUTPUT_CAP')
            with (out/'input_readiness.json.pending').open('xb') as f:
                f.write(raw)
            (out/'input_readiness.json.pending').rename(out/'input_readiness.json')
            print(result['status'],len(summaries),reader.total,rss(),flush=True)
        except BaseException:
            event(log,dict(status='FAILED_RETAINED',prepared_reads=reader.total,unique_read_attempts=len(reader.seen),
                           traceback=traceback.format_exc(),automatic_reread=False))
            raise


if __name__=='__main__':
    main()
