"""Reconcile frozen controls and compile an optional exact G5 prepared key projection."""
from pathlib import Path
from collections import Counter
from itertools import accumulate
from datetime import datetime
import hashlib
import json

HERE = Path(__file__).resolve().parent
PIPE = HERE.parents[1]
ROOT = PIPE.parent
NUM = ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
CTL = ROOT/'中控/新中控接手_2026-12-01'
D73 = NUM/'D_历史ARY剩余174分片输入_v73'
SHARED = PIPE/'history2_shared_201001_v1/shared'
EVID = HERE.parent/'history2_leaf_evidence_v1'
SRC_RULE_FIELDS = ('ticker','dimension','date','reportperiod','fiscalperiod')
ORD = 'parquet_physical_ordinal'
CLIP = '2026-01-02'
COLUMNS = {
    'facts': (ORD,'ticker','dimension','date','reportperiod','fiscalperiod','public_date','revision_state',
              'native_security_id','native_key_state','row_issue_mask','history_use_restriction'),
    'quality': (ORD, *(n for c in SRC_RULE_FIELDS for n in (c,'domain__'+c))),
    'keys': (ORD,'k0','k1','k2','k3'),
}
RETAINED_EXTRA_KEYS = ('d68_selection_state','source_key_context_equal')
LEDGER = []


def check(ok, why):
    if not ok:
        raise ValueError(why)


def read(path, expected=None):
    b = path.read_bytes()
    pin = dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
    if expected is not None:
        check(all(expected[k]==v for k,v in pin.items()), f'PIN_MISMATCH:{path}')
    LEDGER.append(pin)
    return json.loads(b),pin


def pinned(pin):
    return read(Path(pin['path']),pin)[0]


def write(path, data):
    with path.open('x',encoding='utf-8') as f:
        json.dump(data,f,sort_keys=True,ensure_ascii=False,separators=(',',':'))
        f.write('\n')


def match_file(a,b):
    return all(a[x]==b[x] for x in ('path','bytes','sha256'))


def month_id(key):
    return int(key[8:12])*12+int(key[12:14])-1


def iso_month(value):
    y,m=divmod(value,12)
    return f'{y:04d}-{m+1:02d}'


def witness_window(node, purpose):
    end=month_id(node)
    months= (end-17,end-6) if purpose=='carrier' else (end-6,end-6)
    return [iso_month(n) for n in months]


def absence_status(*, coverage_matches, possible_current_or_window_rows, blocked_relevant_candidate,
                   before_or_unknown, decision_uses_individual_regression=False):
    """Proof status only. Unknown applies to this node/native/window by construction."""
    if not coverage_matches or blocked_relevant_candidate:
        return 'UNPROVED'
    if possible_current_or_window_rows and before_or_unknown:
        return 'CANDIDATE_PRESENT_REQUIRES_SELECTION'
    # An RD regression consumes annual history, not just this role's report.
    if decision_uses_individual_regression:
        return 'WINDOW_PROOF_DOES_NOT_CERTIFY_REGRESSION_AXIS'
    return 'PROVED_NO_ADOPTED_ARY_CANDIDATE_IN_FIXED_SNAPSHOT_WINDOW'


def projection(plan):
    rows=0
    body, decoded, groups_count = Counter(),Counter(),Counter()
    footer_objects={}
    files=[]
    pos=0
    for part in plan['source_parts']:
        lo,hi=part['ordinal']
        check(lo==pos and hi-lo+1==part['rows'],'SOURCE_PLAN_ORDINALS')
        pos=hi+1
        rows+=part['rows']
        for role,columns in COLUMNS.items():
            ids=[plan['columns'][role].index(c) for c in columns]
            source=part['roles'][role]
            records=[]
            cursor=lo
            for group in source['groups']:
                start,stop=group['ordinal']
                check(start==cursor and stop-start+1==group['rows'],'ROW_GROUP_ORDINAL_COVERAGE')
                cursor=stop+1
                spans=[group['spans'][i] for i in ids]
                body[role]+=sum(x[1] for x in spans)
                decoded[role]+=sum(x[2] for x in spans)
                groups_count[role]+=1
                check(all(4<=x[0]<x[0]+x[1]<=source['source']['bytes'] for x in spans),'OUTSIDE_SOURCE_RANGE')
                records.append(dict(rg=group['rg'],ordinal=group['ordinal'],rows=group['rows'],spans=spans))
            check(cursor==hi+1,'ROW_GROUP_END')
            pos_footer=source['metadata']['local']
            prev=footer_objects.setdefault(pos_footer['path'],pos_footer)
            check(prev==pos_footer,'FOOTER_PIN_DRIFT')
            files.append(dict(part=part['part_id'],role=role,source=source['source'],
                              footer=source['metadata'],groups=records))
    check(rows==3240442 and len(files)==531,'EXACT_PREPARED_PROJECTION_SCOPE')
    return dict(required_this_turn=False,domain='G5 prepared derivatives; no raw/vendor file opens',
                columns=COLUMNS,files=files,row_group_counts=dict(groups_count),body_bytes=dict(body),
                decoded_page_bytes=dict(decoded),encoded_page_total=sum(body.values()),
                cached_footer_identity_unique=len(footer_objects),
                cached_footer_whole_object_once_ceiling=sum(r['bytes'] for r in footer_objects.values()),
                cached_footer_member_bytes=sum(f['footer']['bytes'] for f in files),
                process_limits=dict(rss_bytes=1<<30,threads=2,output_bytes=32<<20,reserved_free_bytes=8<<30),
                buffering='Only when approved; exact registered page ranges with frozen cached metadata; one part at a time; no value amounts.')


def main():
    d73m,d73mp=read(D73/'delivery_manifest.json')
    d73r,_=read(D73/'DATA_READY.json')
    check(d73r['manifest']==d73mp,'D73_READY_BINDING')
    index,idxpin=read(D73/'prepared_177_index.json')
    back,_=read(D73/'readback.json')
    check(back['current_outputs_index']==idxpin,'D73_INDEX_BINDING')
    plan=pinned(index['source_plan'])
    state=pinned(plan['exact_G5_state'])
    spec=pinned(plan['exact_G5_spec'])
    g5,g5pin=read(CTL/'G5_全财报清洗中控验收_v1.json')
    d73,d73pin=read(CTL/'D73全177财报窄输入三路结构质量中控独立验收_v1.json')
    c88,c88pin=read(CTL/'D72首三财报分片C88真实源对照中控限定验收_v1.json')
    ready,_=read(SHARED/'READY.json')
    shared=pinned(ready['part_index'])
    shared_manifest=pinned(ready['manifest'])
    node_index=pinned(ready['node_index'])
    leaves,leafpin=read(EVID/'actual_v1/result.json')
    leaf_manifest,_=read(EVID/'delivery_manifest.json')
    leaf_entry=leaf_manifest['members']['actual_v1/result.json']
    check(all(leafpin[k]==leaf_entry[k] for k in leaf_entry),'LEAF_AUDIT_BINDING')
    check(g5['rows']==d73['source_physical_rows_per_lane']==state['committed_rows']==state['full_source_rows']
          ==spec['source_rows']==3240442 and state['status']=='COMPLETE' and state['authorized_scope_complete'],
          'FULL_FIXED_ARCHIVE_SCOPE')
    original_rows=spec['row_group_counts']
    starts=[0,*accumulate(original_rows)]
    ids=index['ordered_part_ids']
    slots=[state['committed_parts'],plan['source_parts']]
    check(all([p['part_id'] for p in s]==ids for s in slots) and
          set(shared['parts'])==set(index['parts'])==set(ids) and len(set(ids))==177,'COMPLETE_PART_COVERAGE')
    base=0
    cut=Counter()
    tape_bytes=Counter()
    for p,g in zip(*slots,strict=True):
        pid=p['part_id']
        n=index['parts'][pid]
        part=shared['parts'][pid]
        commit=pinned(n['commit'])
        check(pinned(n['read_started'])=={'part_id':pid,'state':'READ_STARTED_ONCE'},'NATIVE_START')
        check(commit['part_id']==pid and commit['status']=='COMPLETE_INPUT_TAPE' and commit['files']==n['tapes']
              and commit['counts']==n['state_counts'],'PART_COMMIT_EQUALITY')
        for seg in p['source_ranges']:
            rg=seg['rg']
            check(seg['ordinal_start']==base==starts[rg]+seg['offset']
                  and 0<=seg['offset']<seg['offset']+seg['rows']<=original_rows[rg],'ORIGINAL_ROW_GROUP_COVERAGE')
            base+=seg['rows']
        check(n['ordinal_range']==part['ordinal_range']==g['ordinal']==[p['ordinal_min'], p['ordinal_max']]
              and sum(commit['counts'].values())==p['rows']==g['rows'],'SOURCE_PART_CENSUS')
        retained=sum(v for k,v in commit['counts'].items() if k.startswith('PRESERVED'))
        check(retained==part['number']==n['retained_rows'],'RETAINED_ROW_COUNT')
        for role in COLUMNS:
            original=n['tapes'][role]
            shared_file=part['files'][role]
            copied=part['source_files'][role]
            rel=str(Path(shared_file['path']).relative_to(SHARED))
            check(match_file(original,copied) and original['sha256']==shared_file['sha256']
                  and original['bytes']==shared_file['bytes'] and shared_manifest['members'][rel]==shared_file
                  and match_file({**p[role], 'path': str(Path(plan['exact_G5_state']['path']).parent/p[role]['path'])},
                                 g['roles'][role]['source']),'SOURCE_COPY_AND_G5_PIN_CHAIN')
            tape_bytes[role]+=original['bytes']
        cut.update(commit['counts'])
    check(base==starts[-1]==3240442 and sum(cut.values())==base and cut['PRESERVED_ARY_INPUT']==180986
          and d73['tapes']==531 and ready['prepared_opens']==535 and leaves['certified_absence_entries']==0,
          'CENSUS_AND_RUNTIME_CHECKS')
    consumers=[]
    for name,entry in sorted(node_index['nodes'].items()):
        uses=sorted({use['use'] for use in entry['uses']})
        asof=entry['node']['asof_at']
        check(datetime.fromisoformat(asof).date().isoformat()<CLIP,'FUTURE_FILTER_OUTSIDE_NODE')
        consumers.append(dict(node=name,asof=asof,uses=uses,carrier_months=witness_window(name,'carrier'),
                              current_rd_cohort_report_month=witness_window(name,'cohort')[0],
                              qualification=entry['census']))
    job=projection(plan)
    p=HERE/'optional_g5_key_projection.json'
    write(p,job)
    outf=dict(status='SNAPSHOT_DOMAIN_RECONCILED_NO_NEW_ABSENCE_CERTIFICATES',
             source_snapshot=dict(snapshot_id=spec['source_snapshot_id'],file_id=spec['source_file_id'],
                                  physical_parts=len(ids),physical_rows=base,physical_row_groups=len(original_rows),
                                  source_row_group_counts=original_rows,ordinal_range=[0,base-1],
                                  candidate_key=spec['candidate_keys'],future_filing_discard_boundary=CLIP,
                                  state_spec_hash=state['spec_hash'],source_file_bytes=spec['source_bytes']),
             source_census=cut,tape_body_bytes_by_lane=tape_bytes,shared_declared_input_files=ready['prepared_opens'],
             historical_nodes=consumers,output_scope=5190,raw_and_prepared_bodies_opened=0,new_factor_calls=0,
             published_absence_certificates=0,control_reads=len(LEDGER),control_bytes=sum(p['bytes'] for p in LEDGER),
             linked_acceptance_receipts=[g5pin,d73pin,c88pin],read_ledger=LEDGER,
             optional_projection={k:v for k,v in job.items() if k!='files'},
             optional_projection_sha=hashlib.sha256(p.read_bytes()).hexdigest())
    write(HERE/'result.json',outf)
    print(json.dumps({k:outf[k] for k in ('status','source_census','control_reads','control_bytes','optional_projection')},
                     ensure_ascii=False))


if __name__=='__main__':
    main()
