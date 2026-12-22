"""B62 independent financial pilot comparison. No producer imports or computation."""
from argparse import ArgumentParser
from bisect import bisect_right
from calendar import monthrange
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from time import monotonic
from zoneinfo import ZoneInfo
import gzip
import io
import csv
import json
import os
import re
import resource
import sys

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
B60=N/'B_财报162四锚点独立真实预期_v60'
B61=N/'B_D60财报版本修复独立复验_v61'
B60_SHA='089ca67bb438c6ccb9ea392bac2344f5db4817be2840f33e6420b469c4ccb439'
B61_SHA='565e4c7ab98597519d0a7ff36e7dc2206a18346fc00b4216b5aff1f29cc270f7'
D60_SHA='9d2ff29b653065de1d8c09c3df61c13d3ae9b62b55dabe78a908ea7c60e2aa66'
D61=N/'D_财报162真实试点_v61'
D61_SHA='111aaf9941fac7451a876211ecdecf5a0546949911871c892bc89ef7959d75db'
PRODUCER=N/'D_财报原生版本证据修复_v60/real_pilot_v1'
KNOWN_CANDIDATE=dict(bytes=1309126,sha256='615560762daa0f7c6b73b9e3f3d5b20cea4c2d7e8b753c16c8c8baa098dbd6eb',
    plain_bytes=45325646,plain_sha256='66190b324970befe62b5ad8902fc25243cc413cc3050cfe636b2bc774099e454',rows=2592)
VERSION='D60_FISCAL162_NATIVE_VERSION_CONTEXT_V1'
ORD='parquet_physical_ordinal'
UNIT='NATIVE_REPORTING_CURRENCY_NOT_ROW_CERTIFIED'
CAP=dict(expected=8<<20,new=16<<20,control=32<<20,rss=1<<30,output=16<<20)
ID_FIELDS=('source_id','period_id','security_id','component_id')
RATIONAL=re.compile(r'(?:0|-?[1-9][0-9]*)(?:/[1-9][0-9]*)?\Z')
STATE={'VALID':'VALID','SOURCE_MISSING':'SOURCE_NULL','HELD_UNKNOWN':'HELD',
       'REJECTED_QUALITY':'HELD','REJECTED_NONRELIANCE':'HELD','CACHE_GAP':'CACHE_GAP'}
NOTE=re.compile(r'D55:NOTICE:([1-9][0-9]*)\Z')
IDENTITY_KEY=('201801','SHARADAR:114116')


def need(condition,issue):
    if not condition:
        raise ValueError(issue)


def sha(data):
    return sha256(memoryview(data)).hexdigest()


def canon(data):
    return json.dumps(data,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def clock(value):
    if value is None:
        return None
    need(isinstance(value,str),'TIME_STRING_REQUIRED')
    t=datetime.fromisoformat(value)
    need(t.tzinfo is not None,'TIMEZONE_REQUIRED')
    return t.astimezone(timezone.utc)


def unique(records,key):
    out={}
    for row in records:
        k=key(row)
        need(k not in out,'DUPLICATE_INDEX_KEY')
        out[k]=row
    return out


def fields(rec):
    return {f.rsplit('.',1)[-1] for f in (*rec['effective_fields'],*rec['additional_preparation_fields'])}


def ordinal_list(rec):
    return (isinstance(rec,list) and len(rec)==len(set(rec)) and all(type(o) is int and o>=0 for o in rec))


def month_index(day):
    d=date.fromisoformat(day)
    return 12*d.year+d.month-1


def month_label(m):
    return f'{m//12:04d}-{m%12+1:02d}'


def model_lookup(session_rows):
    dates=[date.fromisoformat(r['session_date']) for r in session_rows]
    times=[clock(r['close']) for r in session_rows]
    need(dates==sorted(set(dates)) and len(dates)==len(times),'MODEL_REFERENCE_CALENDAR')
    def next_model(m,month_start):
        y,mon=divmod(m,12);mon+=1
        anchor=date(y,mon,1 if month_start else monthrange(y,mon)[1])
        i=bisect_right(dates,anchor)
        return times[i] if i<len(times) else None
    return next_model


class Inputs:
    def __init__(self):
        self.count=Counter()
        self.opens={}
        self.expected_decoded=0

    def read(self,path,pin,category):
        path=path.resolve()
        need(path not in self.opens,'INPUT_REOPEN:'+str(path))
        size=path.stat().st_size
        extra=self.expected_decoded if category=='expected' else 0
        need(self.count[category]+extra+size<=CAP[category],'BOUNDED_INPUT_CAP:'+category)
        if isinstance(pin,dict):
            need(pin['bytes']==size,'SIZE_MISMATCH:'+str(path))
        b=path.read_bytes()
        digest=pin['sha256'] if isinstance(pin,dict) else pin
        need(len(b)==size and sha(b)==digest,'CONTENT_PIN_DRIFT:'+str(path))
        self.count[category]+=size
        self.opens[path]=dict(category=category,bytes=size,sha256=digest)
        return b

    def charge(self,n):
        self.expected_decoded+=n
        need(self.expected_decoded+self.count['expected']<=CAP['expected'],'EXPECTED_ENCODED_AND_DECODED_CAP')
        need(rss()<=CAP['rss'],'RSS_CAP')

    def manifest(self,p,sha256):
        m=json.loads(self.read(p,sha256,'control'))
        return m,{(p.parent/Path(x.get('relative_path',x.get('path')))).resolve():x for x in m['files']}

    def expected_gzip(self,p,pin,outcome):
        b=self.read(p,pin,'expected')
        need(sha(b)==outcome['compressed_sha256'],'PREDECLARED_COMPRESSED_PIN')
        digest=sha256()
        result=[]
        with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
            for line in f:
                self.charge(len(line))
                digest.update(line)
                result.append(json.loads(line))
        need(digest.hexdigest()==outcome['content_sha256'] and len(result)==outcome['rows'],'PREDECLARED_DECODED_PIN')
        return result


def header_bind(io):
    _,m60=io.manifest(B60/'delivery_manifest.json',B60_SHA)
    _,m61=io.manifest(B61/'delivery_manifest.json',B61_SHA)
    p=B60/'EXPECTATIONS_READY.json'
    expected=json.loads(io.read(p,m60[p],'control'))
    q=B61/'QA_READY.json'
    reviewed=json.loads(io.read(q,m61[q],'control'))
    need(expected['status']=='FROZEN_PREDECLARED_EXPECTATIONS_NO_PRODUCER_RESULT_READ'
        and expected['expected_keys']==2592 and reviewed['d60_exact_manifest']==D60_SHA
        and reviewed['b60_expected_first_frozen_manifest']==B60_SHA
        and reviewed['original_18_selection']==18 and reviewed['full_artificial_810_keys']==810,'PREDECLARATION_AND_REVIEW_BINDING')
    return expected,m60


def expectation_indices(inp,rec,m60):
    amounts={}
    for item in rec['outcomes']:
        path=B60/item['path']
        amounts[item['path']]=inp.expected_gzip(path,m60[path],item)
    exp=unique(amounts['expected_keys.jsonl.gz'],lambda x:tuple(x['key']))
    reports={}
    for c in amounts['case_field_expectations.jsonl.gz']:
        need(c['case'] not in reports,'DUPLICATE_CASE')
        reports[c['case']]=dict(c,_reports=unique(c['reports'],lambda r:(r['dimension'],r['reportperiod'])))
    lineage=unique(amounts['input_lineage.jsonl.gz'],lambda x:x['ordinal'])
    q=B60/'checked_inputs/candidate_field_quality.parquet'
    raw=inp.read(q,m60[q],'expected')
    table=pq.read_table(pa.BufferReader(raw),use_threads=False)
    inp.charge(table.nbytes)
    q_by_ord=unique(table.to_pylist(),lambda x:x[ORD])
    cal=B60/'checked_inputs/XNAS_alias_schedule_1971_2026.csv.gz'
    b=inp.read(cal,m60[cal],'expected')
    with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
        maximum=CAP['expected']-inp.count['expected']-inp.expected_decoded
        decoded=f.read(maximum+1)
    inp.charge(len(decoded))
    model=model_lookup(list(csv.DictReader(io.StringIO(decoded.decode('utf-8-sig')))))
    need(len(exp)==2592 and len(reports)==16 and len(lineage)==722 and set(lineage)==set(q_by_ord),'EXPECTED_SCOPE_SHAPE')
    need(sum(x['unique_state']=='FINITE' for x in exp.values())==29
         and sum(x['unique_state']=='HELD' for x in exp.values())==162,'EXPECTED_STRICT_COUNTS')
    return exp,reports,lineage,q_by_ord,model


class Notes:
    def __init__(self):
        self.issues=Counter()
        self.examples=defaultdict(list)
        self.cover=Counter()
        self.by_key=defaultdict(Counter)

    def test(self,kind,okay,key,context=None):
        self.cover[kind]+=1
        if okay:
            return
        self.issues[kind]+=1
        self.by_key[tuple(key)][kind]+=1
        if len(self.examples[kind])<6:
            self.examples[kind].append(dict(key=key,context=context))

    def observe(self, r, want, case, lineage, q, model_lookup_at, origin='REAL'):
        k=tuple(r.get(f) for f in ID_FIELDS)
        ck=lambda tag,good,detail=None:self.test(tag,good,k,detail)
        sid=r['security_id']
        request_clock=clock(want['score_at'])
        published=clock(r.get('signal_available_at'))
        ck('exact_key',list(k)==want['key'])
        ck('source_project_versions',
           (r.get('source_version'),r.get('project_version'))==(want['source_version'],want['project_version']))
        ck('pinned_context_version',r.get('context_version')==VERSION)
        ck('output_unit',r.get('unit_basis')==want['output_unit'])
        ck('parameters',r.get('parameters')==want['parameters'])
        ck('request_clock_exact',published==request_clock)
        ck('native_origin_and_actual_unknown',
            r.get('origin')==origin and 'actual_published_at' in r and r['actual_published_at'] is None
            and 'actual_available_at'in r and r['actual_available_at'] is None and r.get('score') is None
            and r.get('historical_currency_or_entity_proven') is False)
        ck('declared_exact_scalar_type',r.get('raw_kind')==want['value_kind']=='rational_exact')
        ck('allowed_state_shape_only',r.get('state') in want['allowed_states'])
        proof=r.get('reason')
        ck('explicit_output_state_reason',isinstance(proof,str) and bool(proof))
        value=None
        if r['state']=='FINITE':
            token=r.get('raw_exact')
            is_token=isinstance(token,str) and len(token)<=320 and RATIONAL.fullmatch(token) is not None
            ck('canonical_rational_or_null',is_token)
            if is_token:
                value=Fraction(token)
                ck('wire_rational_exact_consistency',
                   str(value)==token==r.get('raw_value') and str(value.numerator)==r.get('raw_numerator')
                   and str(value.denominator)==r.get('raw_denominator'))
        else:
            ck('canonical_rational_or_null',all(key in r and r[key] is None for key in
                 ('raw_exact','raw_value','raw_numerator','raw_denominator')))
        if want['unique_state'] is not None:
            ck('unique_predeclared_state',r['state']==want['unique_state'])
        if want['unique_state']=='FINITE':
            ck('predeclared_exact_fraction',value==Fraction(want['oracle']['value']),
               {'expected':want['oracle']['value'],'actual':None if value is None else str(value)})
        if (r['period_id'],sid)==IDENTITY_KEY:
            held=r.get('native_held_candidate_ordinals')
            ck('all_identity_held_without_numeric_leaves',r['state']=='HELD' and not r.get('used') and value is None
               and isinstance(proof,str) and 'IDENTITY' in proof and ordinal_list(held)
               and set(held)==set(case['visible_mismatch_ordinals']))
        used=r.get('used')
        ck('complete_declared_leaf_list',isinstance(used,list) and (r['state']!='FINITE' or len(used)>0))
        if not isinstance(used,list):
            return
        times=[]
        seen_evidence=set()
        declared_fields=fields(want)
        # Even broad formula rows must prove each emitted leaf against the independently
        # selected vintage, not simply one of the allowable scalar result states.
        for leaf in used:
            if not isinstance(leaf,dict) or not isinstance(leaf.get('source_ref'),dict):
                ck('known_leaf_contract',False);continue
            sr=leaf['source_ref']
            which=(leaf.get('dimension'),leaf.get('reportperiod'))
            group=case['_reports'].get(which)
            ns=sr.get('namespace')
            refdesc=dict(dimension=which[0],reportperiod=which[1],field=leaf.get('field'),
                         namespace=ns)
            ck('leaf_input_origin',sr.get('input_origin')==origin,refdesc)
            native_at=clock(leaf.get('native_assumed_available_at'))
            model=clock(leaf.get('model_anchor_next_session_close'))
            if native_at is not None: times.append(native_at)
            if model is not None: times.append(model)
            ck('source_leaf_no_future',native_at is None or native_at<=request_clock,refdesc)
            ck('cause_for_future_model_guard',model is None or model<=request_clock or
               r['state']=='HELD' and proof=='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',refdesc)
            if ns=='REAL_PREPARED_FIELD_CARRY_GAP':
                prefix='FIELD_CARRY_GAP:'+sid+':'+which[0]+':'
                loc=sr.get('locator','')
                remainder=loc.removeprefix(prefix).split(':')
                ck('explicit_local_calendar_gap_no_value_or_clock',
                    which[1] is None and leaf.get('field') in declared_fields and loc.startswith(prefix)
                    and len(remainder)==2 and re.fullmatch(r'\d{4}-(0[1-9]|1[0-2])',remainder[0]) is not None
                    and remainder[0]<=r['period_id'][:4]+'-'+r['period_id'][4:]
                    and remainder[1]==leaf['field'] and native_at is None and model is None
                    and not sr.get('used_versions'),refdesc)
                continue
            if ns=='REAL_PREPARED_REPORT_GAP':
                pidx=month_index(which[1])
                ck('unresolved_quarter_carry_bounds_and_no_numeric_claim',
                    which[0]=='ARQ' and leaf.get('field') in declared_fields
                    and sr.get('locator')==f"UNKNOWN_ARQ_FIELD_CARRY:{sid}:{which[1]}:{leaf['field']}"
                    and leaf.get('possible_carry_month_bounds')==[month_label(pidx+3),month_label(pidx+8)]
                    and leaf.get('uncertainty')=='NO_ASOF_FIELD_OR_FILING_DAY'
                    and (group is None or not ordinal_list(group['latest_ordinals']) or len(group['latest_ordinals'])!=1)
                    and native_at is model is None and not sr.get('used_versions'),refdesc)
                continue
            ck('leaf_report_on_case_axis',group is not None,refdesc)
            if group is None:
                continue
            rm=month_index(which[1])
            ck('exact_report_locator',sr.get('locator')=='D59:REPORT:'+sid+':'+which[0]+':'+which[1],refdesc)
            if ns=='D59_NATIVE_REPORT_CATALOG':
                ords=sr.get('version_ordinals')
                ck('catalog_leaf_ordinal_membership',
                   leaf.get('field') is None and leaf.get('requested_field')=='ROW_MEMBERSHIP_ONLY'
                   and ordinal_list(ords) and set(ords)==set(group['visible']),refdesc)
                ck('catalog_leaf_first_claimable_clock',
                   sr.get('clock_bound') is (group['first_clock'] is not None) and
                   native_at==clock(group['first_clock']),refdesc)
                ck('independent_membership_month_end_model_clock',model==model_lookup_at(rm+4,False),refdesc)
                continue
            if ns!='D59_NATIVE_FIELD':
                ck('known_leaf_contract',False,refdesc)
                continue
            name=leaf.get('field')
            cell=group['cells'].get(name)
            ck('leaf_field_declared',name in declared_fields and cell is not None,refdesc)
            if cell is None:
                continue
            vrs=sr.get('used_versions')
            good_vers=isinstance(vrs,list) and all(isinstance(x,dict) for x in vrs)
            ck('field_versions_present',good_vers,refdesc)
            if not good_vers:
                continue
            osids=[v.get(ORD) for v in vrs]
            ck('exact_independent_chosen_field_vintage',
               ordinal_list(osids) and set(osids)==set(cell['ord']),refdesc)
            ck('field_notice_and_latest_selected_clock',
               native_at==clock(cell['clock']) and sr.get('selected_filing_day')==group['latest_filing'],refdesc)
            if r['source_id'].startswith('OSAP:'):
                filing_month=month_index(group['latest_filing'])
                m=rm+6 if which[0]=='ARY' else max(rm+3,filing_month)
                ck('independent_field_author_anchor_clock',
                    (which[0]=='ARY' or filing_month-rm<=6) and model==model_lookup_at(m,True),refdesc)
            elif model is not None:
                ck('independent_field_author_anchor_clock',model==model_lookup_at(rm+4,False),refdesc)
            ck('field_quality_state',STATE.get(sr.get('cell_state'))==cell['state'],refdesc)
            marks=sr.get('notice_locators')
            parsed=[NOTE.fullmatch(s) if isinstance(s,str) else None for s in marks] if isinstance(marks,list) else [None]
            ck('exact_scope_only_notice_dependencies',
               all(parsed) and set(int(m[1]) for m in parsed)==set(cell['notice_refs']),refdesc)
            for v in vrs:
                oid=v.get(ORD)
                l=lineage.get(oid)
                qq=q.get(oid)
                if l is None or qq is None:
                    ck('original_ordinal_known',False,dict(**refdesc,ordinal=oid));continue
                physical=l['source_locator']
                vk=v.get('source_key_locator') or {}
                basis=v.get('issuer_currency_basis') or {}
                ck('source_native_and_version_attribution',
                    l['requested_native_id']==sid==l['decoded_native_id']==v.get('decoded_native_id')
                    and l['dimension']==which[0] and l['reportperiod']==which[1]
                    and v.get('filing_day')==l['filing_day']
                    and clock(v.get('modeled_version_clock'))==clock(l['model_clock'])<=request_clock
                    and v.get('revision_state')=='AR',dict(**refdesc,ordinal=oid))
                ck('full_physical_and_key_locator',
                    v.get('raw_source_row_group')==physical['raw_rg'] and v.get('raw_source_row_offset')==physical['raw_offset']
                    and vk.get(ORD)==physical['source_ordinal']==oid
                    and all(vk.get(a)==physical[b] for a,b in (
                        ('part_id','key_part'),('key_source_path','key_source'),('key_source_sha256','key_sha256'),
                        ('key_rg','key_rg'),('key_row_in_rg','key_row_in_rg'),('key_row_in_file','key_row_in_file'))),
                    dict(**refdesc,ordinal=oid))
                ck('quality_parse_and_domain_original_exact',name in qq and ('domain__'+name) in qq and
                   (v.get('parse'),v.get('domain'))==(qq[name],qq['domain__'+name]),dict(**refdesc,ordinal=oid))
                ck('snapshot_report_currency_and_entity_boundary',
                    v.get('reporting_currency_snapshot')==l['snapshot_currency'] and basis.get('application_identity')==sid
                    and basis.get('currency_basis')==UNIT and basis.get('historical_currency_claim') is False
                    and basis.get('historical_entity_claim') is False,dict(**refdesc,ordinal=oid))
                ck('expected_direct_context_vintage_binding',
                   v.get('vintage_binding_state')=='BOUND_CANDIDATE_CLOCKED'
                   if l['native_row_eligible_for_snapshot_context'] else
                   str(v.get('vintage_binding_state','')).startswith('HELD'),dict(**refdesc,ordinal=oid))
                seen_evidence.add((which[1],name,oid))
        ck('row_latest_clock_derived_from_used_leaves',
           clock(r.get('latest_input_available_at'))==max(times,default=None))
        if want['unique_state']=='FINITE':
            req=set((x['report_period'],x['field'],o) for x in want['oracle']['refs'] for o in x['source_ordinals'])
            ck('predeclared_arithmetic_inputs_represented',req<=seen_evidence)
        if want['unique_state'] is None:
            self.cover['broad_case_leaf_validated' if seen_evidence else 'broad_case_no_numeric_leaf_to_verify']+=1


def compare(args):
    inputs=Inputs()
    exp_inputs,b60=header_bind(inputs)
    if args.preflight:
        return dict(status='READY_PINNED_EXPECTATIONS_ONLY',control_bytes=inputs.count['control'],candidate_opens=0)
    manifest=args.candidate_manifest.resolve()
    candidate=args.candidate_result.resolve()
    need(args.candidate_sha==D61_SHA and manifest==D61/'delivery_manifest.json'
         and candidate==PRODUCER/'pilot_rows.ndjson.gz','EXACT_ADOPTED_D61_CANDIDATE_PATHS_REQUIRED')
    m,_=inputs.manifest(manifest,args.candidate_sha)
    linked={Path(x['path']):x for x in m['linked_producer_artifacts']}
    source_hashes={x['sha256'] for x in m['source_bindings']}
    need(m['producer_dir']==str(PRODUCER) and {D60_SHA,B60_SHA}<=source_hashes
         and candidate in linked and all(linked[candidate][k]==v for k,v in KNOWN_CANDIDATE.items())
         and m['status']=='PASS_LOCAL_D61_KEY_TYPE_CLOCK_AND_OUTPUT_INTEGRITY_PENDING_INDEPENDENT_ARITHMETIC',
         'NAMED_CANDIDATE_NOT_IN_ADOPTED_FROZEN_LINKS')
    exp,cases,lineage,q,models=expectation_indices(inputs,exp_inputs,b60)
    # Preserve the exact bytes already read for any targeted follow-up. Do not
    # reopen the original producer output even if a local diagnosis is needed.
    saved=H/'candidate_once_checkpoint.ndjson.gz'
    if args.use_local_once_checkpoint:
        b=inputs.read(saved,linked[candidate],'new')
    else:
        need(not saved.exists(),'ORIGINAL_ALREADY_READ_USE_CHECKPOINT')
        b=inputs.read(candidate,linked[candidate],'new')
        need(sum(x.stat().st_size for x in H.rglob('*') if x.is_file())+len(b)<=CAP['output'],'LOCAL_CHECKPOINT_OUTPUT_CAP')
        with saved.with_suffix('.partial').open('xb') as f:
            f.write(b);f.flush();os.fsync(f.fileno())
        saved.with_suffix('.partial').rename(saved)
    seen=set(); shape=Counter(); notes=Notes(); raw_bytes=0
    actual_plain=sha256()
    with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
        for line in iter(lambda:f.readline((2<<20)+1),b''):
            raw_bytes+=len(line)
            need(len(line)<=2<<20 and raw_bytes<=KNOWN_CANDIDATE['plain_bytes'] and rss()<=CAP['rss'],
                 'CANDIDATE_PLAINTEXT_OR_RSS_BOUND')
            actual_plain.update(line)
            row=json.loads(line)
            k=tuple(row.get(x) for x in ID_FIELDS)
            notes.test('unique_producer_key',k not in seen,k)
            if k in seen:
                continue
            seen.add(k)
            w=exp.get(k)
            notes.test('producer_key_frozen_expected',w is not None,k)
            if w is None:
                continue
            try:
                notes.observe(row,w,cases[w['context']],lineage,q,models)
            except (ValueError,KeyError,TypeError,AttributeError) as exc:
                notes.test('row_or_leaf_cannot_be_decoded',False,k,{'error':str(exc)})
            shape[row.get('state')]+=1
    for k in sorted(set(exp)-seen):
        notes.test('expected_key_missing',False,k)
    need(raw_bytes==KNOWN_CANDIDATE['plain_bytes'] and actual_plain.hexdigest()==KNOWN_CANDIDATE['plain_sha256'],
         'CANDIDATE_PLAINTEXT_SIZE_AND_HASH')
    return dict(status='COMPARISON_HAS_DIFFERENCES' if notes.issues else 'PASS_DECLARED_SCOPE_AND_REFERENCED_LEAVES',
        key_count=len(seen),expected_count=2592,producer_states=dict(shape),
        issues=dict(notes.issues),limited_examples=dict(notes.examples),check_counts=dict(notes.cover),
        every_affected_key=[dict(key=k,counts=v) for k,v in sorted(notes.by_key.items())],
        unique_fraction_expected=29,mismatch_held_expected=162,state_allowed_set_only=2401,
        untested='Complete numerical recomputation for 2401 broad keys and 202012 historic regression',
        raw_source_opens=0,original_D55_D57_opens=0,effect_tests=0,
        evidence=dict(candidate_manifest=str(manifest),candidate_manifest_sha=args.candidate_sha,
           candidate_member=str(candidate),candidate_member_sha=linked[candidate]['sha256'],
           candidate_decoded_bytes=raw_bytes,candidate_decoded_sha256=actual_plain.hexdigest(),
           local_once_checkpoint=str(saved),original_candidate_opened_this_run=not args.use_local_once_checkpoint,
           read_counts=dict(inputs.count),expected_decoded_bytes=inputs.expected_decoded,
           input_reads=[dict(path=str(p),**m) for p,m in inputs.opens.items()]))


def main():
    t=monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    p=ArgumentParser()
    p.add_argument('--preflight',action='store_true')
    p.add_argument('--candidate-manifest',type=Path)
    p.add_argument('--candidate-sha')
    p.add_argument('--candidate-result',type=Path)
    p.add_argument('--use-local-once-checkpoint',action='store_true')
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    need(a.preflight or all((a.candidate_manifest,a.candidate_sha,a.candidate_result)),'MISSING_ACTUAL_ADOPTED_CANDIDATE_PIN')
    out=a.out.resolve()
    need(out.is_relative_to(H) and not out.exists(),'EXCLUSIVE_B62_OUTPUT_REQUIRED')
    result=compare(a)
    result.update(pid=os.getpid(),rss_bytes=rss(),elapsed_seconds=monotonic()-t,
        at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),threads=[pa.cpu_count(),pa.io_thread_count()])
    raw=canon(result)+b'\n'
    need(sum(x.stat().st_size for x in H.rglob('*') if x.is_file())+len(raw)<=CAP['output'],'OUTPUT_CAP')
    with out.open('xb') as f:
        f.write(raw);f.flush();os.fsync(f.fileno())
    print(json.dumps({k:result[k] for k in ('status','pid','rss_bytes')}))


if __name__=='__main__':
    main()
