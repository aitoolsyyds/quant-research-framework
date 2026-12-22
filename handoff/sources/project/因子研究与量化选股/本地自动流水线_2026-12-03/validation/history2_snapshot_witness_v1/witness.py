"""Produce bounded fixed-snapshot facts from retained candidate and key evidence."""
from collections import Counter, defaultdict
from datetime import date, datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import sys

import numpy as np

HERE = Path(__file__).resolve().parent
VAL = HERE.parent
SHARED = VAL.parent/'history2_shared_201001_v1/shared'
LEAF = VAL/'history2_leaf_evidence_v1'
PLAN = VAL/'coverage_repair_plan_v1'
CURRENT = 'HISTORY:201001'
SNAPSHOT_SCOPE = 'FIXED_PURCHASED_SNAPSHOT_ONLY'
BOUND = 'BOUND_CANDIDATE_CLOCKED'
ABSENT = 'SNAPSHOT_NO_ARY_CANDIDATE_VISIBLE_IN_ROLE_WINDOW'
UNKNOWN = 'UNKNOWN_POTENTIAL_CANDIDATE_OR_WINDOW'


def check(state, why):
    if not state:
        raise ValueError(why)


def encode(value):
    return (json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'))+'\n').encode()


def write(path, value):
    with path.open('xb') as f:
        f.write(encode(value))


class Reader:
    def __init__(self):
        self.ledger = []
        self.opened = set()

    def get(self, p, pin=None):
        p = Path(p)
        check(p.resolve()==p and p not in self.opened,'PATH_OR_REOPEN')
        self.opened.add(p)
        data = p.read_bytes()
        entry=dict(path=str(p),bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
        self.ledger.append(entry)
        check(pin is None or all(k not in pin or pin[k]==v for k,v in entry.items()),f'INPUT_PIN:{p}')
        check(sum(x['bytes'] for x in self.ledger) <= 32<<20,'EVIDENCE_READ_CAP')
        return data

    def json(self,p,pin=None):
        return json.loads(self.get(p,pin))

    def pinned(self,pin):
        return self.get(pin['path'],pin)


def month(x):
    return int(x[:4])*12+int(x[5:7])-1


def in_months(rp, months):
    return month(months[0])<=month(rp)<=month(months[1])


def classify(rows, months, cut):
    sources = defaultdict(list)
    for row in rows:
        if row['role']=='DECODED_DIFFERENT_NATIVE_DIAGNOSTIC':
            reason='DIFFERENT_DECODED_NATIVE_NOT_ADOPTED_MATCH'
        elif row['model_clock'] and datetime.fromisoformat(row['model_clock'])>cut:
            reason='VERIFIED_MODEL_CLOCK_AFTER_NODE'
        elif row['reportperiod'] and not in_months(row['reportperiod'],months):
            reason='KNOWN_REPORTPERIOD_OUTSIDE_ROLE_WINDOW'
        elif row['role']!='RETAINED_REPORT_CANDIDATE' or row['binding']!=BOUND or not row['model_clock']:
            reason='POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK'
        else:
            reason='VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION'
        sources[reason].append(row)
    visible = sources.get('VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION',[])
    unsure = sources.get('POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK',[])
    if unsure:
        state, reason = UNKNOWN, 'RELEVANT_UNRESOLVED_CANDIDATE_RETAINED'
    elif visible:
        state, reason = 'VISIBLE_ARY_CANDIDATE_IN_ROLE_WINDOW','REPORT_COVERAGE_ONLY_REQUIRES_FIELD_SELECTION'
    else:
        if not rows:
            reason='NO_RETAINED_ROW_FOR_ADOPTED_NATIVE_OR_POTENTIAL_ALIAS'
        elif not any(r['role']!='DECODED_DIFFERENT_NATIVE_DIAGNOSTIC' for r in rows):
            reason='ONLY_DIFFERENT_DECODED_NATIVE_DIAGNOSTICS'
        else:
            reason='ALL_ADOPTED_OR_POTENTIAL_VERSIONS_OUTSIDE_WINDOW_OR_AFTER_CUTOFF'
        state=ABSENT
    return state,reason,dict(sources)


def row_record(pid, role, rp, row):
    return dict(part=pid,ordinal=row['ordinal'],role=role,reportperiod=rp,filing=row['filing'],
                model_clock=row['model_available_at'],binding=row['binding'],
                decoded_native=row['decoded_native'],fields=row.get('fields_before_vintage_selection'))


def part_records(side, pid, targets, expected):
    physical=side['physical_evidence']
    axis=np.array([r['ordinal'] for r in physical],dtype='<i8')
    check(side['part']==pid and len(axis)==expected['number'] and len(axis)>0
          and np.all(axis[1:]>axis[:-1]) and expected['ordinal_range'][0]<=axis[0]<=axis[-1]<=expected['ordinal_range'][1]
          and hashlib.sha256(axis.tobytes()).hexdigest()==expected['per_part_ordinal_sha256'],'PART_ORDINAL_PROOF')
    refs={r['ordinal']:r for r in physical}
    seen=set()
    out=[]
    for lane, name in (('candidates','native'),('diagnostic_only_or_unscoped','candidate_native')):
        for row in side[lane]:
            sid,ordn=row[name],row['ordinal']
            proof=refs[ordn]
            check(row['decoded_native']==proof['decoded_native'],'PHYSICAL_NATIVE_EVIDENCE')
            seen.add((ordn,sid))
            if sid not in targets:
                continue
            if lane=='candidates':
                check(row['decoded_native'] in (None,sid),'CANDIDATE_CROSS_NATIVE')
                out.append((sid,row_record(pid,'RETAINED_REPORT_CANDIDATE',row['report'],row)))
            else:
                state='DECODED_DIFFERENT_NATIVE_DIAGNOSTIC' if row['decoded_native'] not in (None,sid) else 'POTENTIAL_NATIVE_OR_UNSCOPED_REPORT'
                # A conflicted typed date alone does not rule out the lexical ARY report key.
                rp=row['input_report'] if proof['source_key_context_equal'] else None
                out.append((sid,row_record(pid,state,rp,row)))
    for r in physical:
        named={c['requested_native_id'] for c in r['candidates']}
        check(all((r['ordinal'],sid) in seen for sid in named),'DROPPED_PHYSICAL_CANDIDATE')
        if r['decoded_native'] in targets:
            check((r['ordinal'],r['decoded_native']) in seen,'DROPPED_DIRECT_NATIVE')
    return out,axis


def rows_from(rd, manifest, name):
    return (json.loads(x) for x in gzip.decompress(rd.get(LEAF/name,manifest['members'][name])).splitlines())


def bundle(rd):
    control=rd.json(PLAN/'delivery_manifest.json',{'sha256':'cded07cabc00c263bc6e5ffa8efdbd89bf6be6552ad983652a2649d319b16418'})
    scope=rd.json(PLAN/'result.json',control['members']['result.json'])
    m=rd.json(LEAF/'delivery_manifest.json',{'sha256':'33b40b4599dae3162a9a8bb0a03ff41bcba3edc63c2e4f8f8a0051741c5c3a92'})
    source=rd.json(LEAF/'actual_v1/result.json',m['members']['actual_v1/result.json'])
    ranks=[x for x in rows_from(rd,m,'actual_v1/rank_members.jsonl.gz') if x['state']=='HELD']
    rds=list(rows_from(rd,m,'actual_v1/rd_members.jsonl.gz'))
    shared=rd.json(SHARED/'READY.json')
    check(scope['status']=='SNAPSHOT_DOMAIN_RECONCILED_NO_NEW_ABSENCE_CERTIFICATES'
          and scope['source_snapshot']['physical_rows']==3240442
          and scope['source_snapshot']['physical_row_groups']==27
          and len(ranks)==2630 and len(rds)==669 and len(source['rd_held_targets'])==22
          and len(source['two_target_carrier_cases'])==2,'EXACT_PRIOR_SCOPE')
    planpins={x['path']:x for x in scope['read_ledger']}
    check(shared['manifest']==planpins[shared['manifest']['path']]
          and shared['part_index']==planpins[shared['part_index']['path']]
          and shared['node_index']==planpins[shared['node_index']['path']],'RECONCILED_SHARED_CONTROLS')
    parts=json.loads(rd.pinned(shared['part_index']))['parts']
    members=json.loads(rd.pinned(shared['manifest']))['members']
    idx=json.loads(rd.pinned(shared['node_index']))
    with np.load(io.BytesIO(rd.pinned(members['nodes.npz'])),allow_pickle=False) as arc:
        native=[f'SHARADAR:{int(n)}' for n in arc['native']]
        state=arc['state']
    check(len(set(native))==21052 and state.shape==(19,21052),'FULL_ROSTER_SHAPE')
    rd_cohorts={x['cohort'] for x in rds}
    rd_eligible={}
    for node in sorted(rd_cohorts):
        n=idx['nodes'][node]
        mask=state[n['matrix_row']]
        check(Counter(map(int,mask))=={idx['state_codes'][k]:v for k,v in n['census'].items()},'ROSTER_COUNTS')
        rd_eligible[node]=[sid for sid,flag in zip(native,mask,strict=True) if flag==idx['state_codes']['ELIGIBLE']]
    target={x['native'] for x in ranks} | {x['native'] for x in source['two_target_carrier_cases']}
    target.update(sid for values in rd_eligible.values() for sid in values)
    table=defaultdict(list)
    ordinals=set()
    for pid, part in parts.items():
        pin=part['files']['binding']
        check(members[f'tapes/{pid}/binding.json.gz']==pin,'MANIFEST_BINDING_PIN')
        raw=rd.pinned(pin)
        rows,axis=part_records(json.loads(gzip.decompress(raw)),pid,target,part)
        check(not any(int(v) in ordinals for v in axis),'DUPLICATE_SOURCE_ORDINAL')
        ordinals.update(map(int,axis))
        for sid,row in rows:
            table[sid].append(row)
    check(len(parts)==177 and len(ordinals)==shared['retained_rows']==scope['source_census']['PRESERVED_ARY_INPUT']==180986,
          'COMPLETE_RETAINED_PHYSICAL_AXIS')
    return scope,source,ranks,rds,rd_eligible,table


class Witnesses:
    def __init__(self, scope, table, stream):
        self.nodes={n['node']:n for n in scope['historical_nodes']}
        self.snapshot=scope['source_snapshot']['file_id']
        self.table=table
        self.stream=stream
        self.cache={}
        self.count=Counter()

    def get(self, sid, node, role):
        key=(sid,node,role)
        if key not in self.cache:
            n=self.nodes[node]
            months=n['carrier_months'] if role=='CARRIER' else [n['current_rd_cohort_report_month']]*2
            cut=datetime.fromisoformat(n['asof'])
            state,reason,groups=classify(self.table[sid],months,cut)
            wid='|'.join(key)
            # Preserve undecided and visible candidate locators, and hash/count
            # rejected candidate groups for readback against pinned sidecars.
            detailed={'POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK',
                      'VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION'}
            count={k:len(v) for k,v in groups.items()}
            evidence={k:sorted(v,key=lambda x:(x['ordinal'],x['reportperiod'] or '')) for k,v in groups.items()}
            proved=dict(witness_id=wid,native=sid,node=node,role=role,status=state,reason=reason,
                        model_asof=n['asof'],months=months,snapshot_file_id=self.snapshot,
                        scope=SNAPSHOT_SCOPE,actual_publication=None,group_counts=count,
                        evidence_sha=hashlib.sha256(encode(evidence)).hexdigest(),
                        evidence={k:v for k,v in evidence.items() if k in detailed},
                        exclusion_examples={k:v[:2] for k,v in evidence.items() if k not in detailed})
            self.stream.write(encode(proved))
            self.count[(role,state)]+=1
            self.cache[key]=(wid,state,reason)
        return self.cache[key]


def replay_old_leaf(item):
    return {k:item[k] for k in ('reportperiod','blocker','leaf_evidence') if k in item}


def run(rd,out):
    scope, source, ranks, rd_old, rd_eligible, table=bundle(rd)
    with gzip.open(out/'witnesses.jsonl.gz','wb',compresslevel=4) as f,           gzip.open(out/'rank_2630.jsonl.gz','wb',compresslevel=4) as rf,           gzip.open(out/'rd_cohorts.jsonl.gz','wb',compresslevel=4) as df:
        w=Witnesses(scope,table,f)
        target=[]
        for old in source['two_target_carrier_cases']:
            wid,state,reason=w.get(old['native'],CURRENT,'CARRIER')
            target.append(dict(native=old['native'],old_status='HELD',old_reason=old['blocker'],
                               witness=wid,status=state,reason=reason))
        rank_counts=Counter()
        for old in ranks:
            two={}
            for leg in ('current','lag'):
                node=old[leg]['node']
                wid,state,reason=w.get(old['native'],node,'CARRIER')
                previous=replay_old_leaf(old[leg])
                rank_counts[(leg,previous['blocker'] or 'UNBLOCKED',state)]+=1
                two[leg]=dict(witness=wid,status=state,reason=reason,old=previous)
            rf.write(encode(dict(rank_node=old['rank_node'],native=old['native'],old_status='HELD',**two)))
        rd_index={(x['cohort'],x['native']):x for x in rd_old}
        cohort_counts=defaultdict(Counter)
        samples=[]
        for x in source['rd_held_targets']:
            wid,state,_=w.get(x['native'],x['cohort'],'RD_COHORT')
            samples.append(dict(native=x['native'],cohort=x['cohort'],old_status='HELD',old_reason=x['reason'],
                                witness=wid,status=state))
        for node, members in rd_eligible.items():
            for sid in members:
                wid,state,reason=w.get(sid,node,'RD_COHORT')
                old=rd_index.get((node,sid),{})
                cohort_counts[node][state]+=1
                flds={k:old[k] for k in ('reference_state','strict_gate','reason','leaves') if k in old}
                df.write(encode(dict(cohort=node,native=sid,witness=wid,status=state,reason=reason,old=flds)))
    check(sum(rank_counts.values())==5260 and len(samples)==22 and len(target)==2,'EXACT_EXPECTED_OCCURRENCES')
    write(out/'result.json',dict(status='SNAPSHOT_WITNESSES_PREPARED_FORMAL_RESULTS_UNCHANGED', pid=os.getpid(),
                                rank_member_count=len(ranks),rank_leg_count=5260,rd_sample_count=22,
                                rd_eligible_members_by_cohort=cohort_counts,target_cases=target,rd_samples=samples,
                                rank_legs_by_old_and_witness=[dict(leg=k[0],old=k[1],witness=k[2],n=v)
                                                               for k,v in sorted(rank_counts.items())],
                                unique_witness_counts=[dict(role=k[0],status=k[1],n=v) for k,v in sorted(w.count.items())],
                                evidence_io_bytes=sum(r['bytes'] for r in rd.ledger), evidence_objects=len(rd.ledger),
                                peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                                production_scope_keys=5190,formal_rows_changed=0,g5_prepared_page_reads=0,
                                monetary_columns_read=0,factor_calls=0,effects=False))


def main():
    out=HERE/sys.argv[1]
    out.mkdir()
    check(__import__('shutil').disk_usage(out).free>=8<<30,'DISK_RESERVE')
    rd=Reader()
    try:
        run(rd,out)
        check(sum(p.stat().st_size for p in out.iterdir())<=32<<20,'OUTPUT_CAP')
    finally:
        write(out/'read_ledger.json',rd.ledger)
    print(encode(dict(pid=os.getpid(),exit_ready=True,bytes=sum(x['bytes'] for x in rd.ledger))).decode().strip())


if __name__=='__main__':
    main()
