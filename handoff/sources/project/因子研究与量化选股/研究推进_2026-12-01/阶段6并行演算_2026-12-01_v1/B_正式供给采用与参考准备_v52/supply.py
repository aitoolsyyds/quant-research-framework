"""In-memory B39-style supply binding for the exact A60 pilot, without a file reader."""
from collections import defaultdict
from copy import deepcopy
import csv
from datetime import date,datetime,timezone
import gzip
from hashlib import sha256
import io
import json
import math
import re
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc

from kernel_binding import FIXTURE,REAL,VERSION,bootstrap,module

H=Path(__file__).resolve().parent
FIELDS=('high','low','close','closeadj','closeunadj','volume')
MODE='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
MAX_TABLE_BYTES=64*2**20
MAX_SESSION_ROWS=7400
# Includes the final calendar-only next session; no projected quote is accepted past 2025-12-31.
MAX_SELECTED=15*MAX_SESSION_ROWS
SOURCE_BASE_TYPES={
    'ticker':pa.string(),'date':pa.date32(),'native_security_id':pa.int64(),'security_id':pa.string(),
    'source_row_id':pa.int64(),'source_file_id':pa.string(),'source_snapshot_id':pa.string(),
    'source_row_group':pa.int32(),'source_row_offset':pa.int64(),'parquet_physical_ordinal':pa.int64(),
    'field_issue_mask':pa.uint16(),'native_key_state':pa.string(),'ordinary_observation_ready':pa.bool_(),
    'unit_version':pa.string(),'availability_model_id':pa.string(),'source_lastupdated_date':pa.date32(),
    'available_at':pa.timestamp('ns','UTC'),'published_at':pa.timestamp('ns','UTC'),
    'assumed_available_at':pa.timestamp('ns','UTC'),'assumed_ready_by_request':pa.bool_(),
    **{field:pa.float64() for field in FIELDS},
    **{field+suffix:pa.bool_() for field in FIELDS
       for suffix in ('_purpose_quality_ready','_domain_ready','_usable_by_request')},
}
PROJECTION_METADATA={
    b'scope':b'EXPLICIT_TYPED_PARTS_SELECTED_NATIVE_AND_DATES',
    b'availability_policy':b'assumed_model',
    b'source_observation':b'observed rows only; consumer completes calendar with explicit absence',
}


def clock(value):
    at=datetime.fromisoformat(value) if type(value)is str else value
    if not isinstance(at,datetime) or at.utcoffset() is None:
        raise ValueError('AWARE_ASSUMED_CLOCK')
    return at.astimezone(timezone.utc)


def source_day(value):
    if type(value)is date:
        return value
    if type(value)is str and date.fromisoformat(value).isoformat()==value:
        return date.fromisoformat(value)
    raise ValueError('CANONICAL_SESSION_DATE')


def table_sha(table):
    # Canonical column order and fixed-size IPC batches. No file writes.
    typed=table.select(list(SOURCE_BASE_TYPES)).combine_chunks().replace_schema_metadata(PROJECTION_METADATA)
    with pa.BufferOutputStream() as sink:
        with pa.ipc.new_stream(sink,typed.schema) as writer:
            writer.write_table(typed,max_chunksize=4096)
        return sha256(sink.getvalue()).hexdigest()


def verify_completion(ledger,completion,producer_digest,readset_digest,projection_digest,hash_object,*,expected_run_id):
    """Check the A63 per-invocation run ID jointly with the consumed artifacts."""
    run_id=ledger.get('run_id')
    if (type(run_id)is not str or re.fullmatch(r'[0-9a-f]{32}',run_id) is None
            or ledger.get('complete') is not True or type(completion)is not dict):
        raise ValueError('A61_FRESH_RUN_COMPLETION_REQUIRED')
    if run_id!=expected_run_id:
        raise ValueError('A61_CURRENT_RUN_ID_DRIFT')
    expected=dict(run_id=run_id,state='EXHAUSTED_SUCCESS',
                  producer_manifest_sha256=producer_digest,readset_sha256=readset_digest,
                  projection_sha256=projection_digest,ledger_sha256=hash_object(ledger))
    if completion!=expected:
        raise ValueError('A61_FRESH_RUN_COMPLETION_BINDING')


class Pilot:
    def __init__(self,origin):
        if origin not in {FIXTURE,REAL}:
            raise ValueError('EXPLICIT_REAL_OR_ARTIFICIAL_NATIVE_SHAPE')
        self.origin=origin
        self.pins=json.loads((H/'bindings.json').read_bytes())
        self.buffers={}
        for key,pin in self.pins.items():
            body=Path(pin['path']).read_bytes()
            if len(body)!=pin['bytes'] or sha256(body).hexdigest()!=pin['sha256']:
                raise ValueError('PUBLIC_CONTROL_OR_CODE_PIN_DRIFT:'+key)
            self.buffers[key]=body
        data=lambda k:json.loads(self.buffers[k])
        self.readset=data('a60_first61_exact_price_readset.json')
        self.grid=data('a60_grid_and_counts.json')
        self.a61=data('a61_future_input_binding.json')
        self.d=data('descriptor')
        self.reference_pins={Path(r['path']).name:r for r in self.readset['public_reference_inputs']}
        self.start,self.end=map(source_day,self.readset['input_range'])
        self.mod,self.engine=bootstrap(self.pins,self.buffers,origin,MAX_SESSION_ROWS)
        self.catalog=self.engine.catalog
        self.prefix='A61_REAL:' if origin==REAL else 'SYNTHETIC_A61:'
        self.provenance='A61_REAL_' if origin==REAL else 'SYNTHETIC_A61_'
        self.selected={i for p in self.readset['physical_parts'] for i in p['selected_native_ids']}
        self.schedule,self.requests=self.requests_for_plan()
        assert len(self.selected)==15 and len(self.requests)==987 and len(self.catalog)==61
        local={x:sha256((H/x).read_bytes()).hexdigest() for x in ('supply.py','kernel_binding.py')}
        self.code_hash=self.mod.hash_object(dict(ancestors=self.pins,local=local))

    def requests_for_plan(self):
        endpoint={x['period_id']:x for x in self.grid['monthly_grid']}
        plan=self.readset
        sources=plan['first_sources']
        if len(sources)!=61 or set(sources)!=set(self.catalog):
            raise ValueError('EXACT_A60_61_SOURCE_UNION')
        schedules={}
        keys=set()
        for x in plan['samples']:
            period=x['period_id'];row=endpoint[period]
            if clock(row['primary_decision_at'])!=clock(x['decision_at']) or set(x['native_ids'])!=set(self.grid['sample_ids'][row['decision_date']]):
                raise ValueError('A60_ELIGIBLE_TARGET_DECISION_MISMATCH')
            schedules[period]=dict(period_id=period,observation_endpoint=row['last_session'],score_at=x['decision_at'])
            keys.update((src,native,period,'raw') for native in x['native_ids'] for src in sources)
        extra=plan['extra_regression']
        keys.update((src,extra['native_id'],extra['period_id'],'raw') for src in extra['source_ids'])
        if clock(extra['decision_at'])!=clock(schedules[extra['period_id']]['score_at']):
            raise ValueError('EXTRA11_CLOCK')
        return schedules,keys

    def reference(self,archive_buffers):
        """Parse verified public FF3/RF/calendar bytes supplied by the caller."""
        if self.origin!=REAL:
            raise ValueError('FIXTURE_REFERENCE_SEPARATE')
        if set(archive_buffers)!=set(self.reference_pins):
            raise ValueError('EXACT_PUBLIC_REFERENCE_OBJECTS')
        for name,pin in self.reference_pins.items():
            raw=archive_buffers[name]
            if type(raw)is not bytes or len(raw)!=pin['bytes'] or sha256(raw).hexdigest()!=pin['sha256']:
                raise ValueError('REFERENCE_BYTES_PIN:'+name)
        pk='reference_parser';gk='reference_guard'
        parser=module('_b50_reference_parser',self.pins[pk],self.buffers[pk])
        guard=self.buffers[gk].decode()
        lower=guard.index('SCHEMAS=')
        guard=module('_b50_reference_guard',self.pins[gk],guard[lower:],{'base':parser})
        names={('daily' if '_daily_' in n else 'calendar' if n.endswith('.gz') else 'monthly'):n for n in archive_buffers}
        ff=guard.read_public_archive(io.BytesIO(archive_buffers[names['daily']]),'daily')
        rf=guard.read_public_archive(io.BytesIO(archive_buffers[names['monthly']]),'monthly')
        if ff['source_family']!='FF3' or rf['source_family']!='FF3':
            raise ValueError('DISTINCT_FF3_DAILY_BOOLEAN_AND_MONTHLY_RF')
        with gzip.GzipFile(fileobj=io.BytesIO(archive_buffers[names['calendar']])) as compressed:
            reader=csv.DictReader(io.TextIOWrapper(compressed,encoding='utf-8'))
            timeline=[(source_day(r['session_date']),clock(r['close'])) for r in reader]
        if [x[0] for x in timeline]!=sorted({x[0] for x in timeline}):
            raise ValueError('XNAS_CALENDAR_MONOTONE_UNIQUE')
        # The first 2026 session closes December; the second supplies its modeled ready clock.
        subset=[(d,t) for d,t in timeline if d>=self.start]
        stop=next(i for i,(d,_) in enumerate(subset) if d>self.end)
        subset=subset[:stop+2]
        sessions=[dict(date=d.isoformat(),close_at=t.isoformat(),input_ready_at=subset[i+1][1].isoformat())
                  for i,(d,t) in enumerate(subset[:-1])]
        month_ready={}
        for (d,_),(n,t) in zip(subset,subset[1:]):
            if d.month!=n.month:
                month_ready[d.strftime('%Y%m')]=t.isoformat()
        ff_rows=[];rf_rows=[]
        for cell in sessions:
            d=cell['date'];month=d[:7].replace('-','')
            row=ff['rows'].get(d.replace('-',''))
            if row:
                ff_rows.append(dict(date=d,state='KNOWN',market_nonmissing=row['values']['Mkt-RF'] is not None,
                                    assumed_available_at=month_ready.get(month),
                                    locator=self.prefix+f'FF3:{ff["member"]}:{row["source_line"]}'))
        for month,ready in month_ready.items():
            r=rf['rows'].get(month)
            if r:
                value=None if r['values']['RF'] is None else __import__('decimal').Decimal(r['raw']['RF'])
                rf_rows.append(dict(month=month,state='SOURCE_NULL' if value is None else 'VALID',value=value,
                                    assumed_available_at=ready,locator=self.prefix+f'RF:{rf["member"]}:{r["source_line"]}'))
        return sessions,self.reference_dto(ff_rows,rf_rows)

    def reference_dto(self,ff,rf):
        c=self.engine.code.rf
        return dict(identity=self.provenance+'FF3_FIXED202609',vintage=self.mod.RF_VINTAGE,
                   ff3=dict(family='FF3',route_id=c.MASK_ROUTE,value_kind='BOOL_DATE_VALIDITY_ONLY',rows=ff),
                   rf=dict(route_id=c.RF_ROUTE,frequency='monthly',unit='PERCENT_PER_MONTH',rows=rf))

    def typed_schema(self,table):
        if not isinstance(table,pa.Table) or set(table.column_names)!=set(SOURCE_BASE_TYPES) or len(table.column_names)!=len(SOURCE_BASE_TYPES):
            raise ValueError('EXACT_A61_OBSERVED_ARROW_SCHEMA')
        if table.num_rows>MAX_SELECTED or table.nbytes>MAX_TABLE_BYTES:
            raise ValueError('A60_SELECTED_ARROW_BUDGET')
        if table.schema.metadata!=PROJECTION_METADATA or any(table.schema.field(k).type!=v for k,v in SOURCE_BASE_TYPES.items()):
            raise ValueError('EXACT_A61_TYPED_SCHEMA_AND_ACTUAL_NULL_COLUMNS')
        for field in ('published_at','available_at','ordinary_observation_ready'):
            if table[field].null_count!=table.num_rows:
                raise ValueError('REAL_ACTUAL_PUBLICATION_OR_ROW_QUALIFICATION_UNPROVEN')

    def read_ledger(self,ledger,table):
        if type(ledger)is not dict or ledger.get('complete') is not True or ledger.get('counts',{}).get('selected')!=table.num_rows:
            raise ValueError('COMPLETED_A61_SUPPLY_LEDGER_REQUIRED')
        if self.origin==FIXTURE:
            if ledger.get('fixture_only') is not True:
                raise ValueError('ARTIFICIAL_NATIVE_SHAPE_LEDGER_ONLY')
            return
        if ledger.get('fixture_only') is not None or table.num_rows==0:
            raise ValueError('REAL_LEDGER_ORIGIN')
        counts=ledger['counts']
        limits={'body':self.readset['compressed_numeric_price_projection_bytes'],
                'decoded':self.readset['physical_decode_rows_upper'],'footer':2**20,'selected':MAX_SELECTED}
        if set(counts)!=set(limits) or any(type(counts[k])is not int or not 0<=counts[k]<=v for k,v in limits.items()):
            raise ValueError('A61_REAL_LEDGER_BOUNDS')
        parts={x['source']['path']:x for x in self.readset['physical_parts']}
        seen=set();decoded=selected=0;phases=defaultdict(int)
        for f in ledger['files']:
            path=f['path']
            if path in seen or path not in parts:
                raise ValueError('A61_REAL_PATH_PLAN')
            seen.add(path)
            approved=parts[path]
            ident=f['identity_before'];expected=self.a61['planned_parts'][path]
            if list(ident)!=list(f['identity_after']) or list(ident[-2:])!=[expected['bytes'],expected['mtime_ns']]:
                raise ValueError('A61_REAL_FILE_IDENTITY')
            target={x['row_group']:x['rows'] for x in approved['row_groups']}
            actual={}
            for g in f['row_groups']:
                k=g['row_group']
                if k in actual or g['calls']!=1 or g['columns']!=self.readset['logical_columns'] or g['decoded_rows']!=target.get(k):
                    raise ValueError('A61_REAL_EXACT_RG_COLUMNS')
                actual[k]=g['decoded_rows'];decoded+=g['decoded_rows'];selected+=g['selected_rows']
            if actual!=target:
                raise ValueError('A61_REAL_FULL_GROUP_LEDGER')
            spans=sorted((c['offset'],c['offset']+c['compressed_bytes']) for g in approved['row_groups'] for c in g['chunks'])
            merged=[]
            for lo,hi in spans:
                if merged and merged[-1][1]>=lo:
                    merged[-1]=(merged[-1][0],max(hi,merged[-1][1]))
                else:
                    merged.append((lo,hi))
            for item in f['reads']:
                phase=item['phase'].lower()
                off,n=item['offset'],item['bytes']
                digest=item['sha256']
                if phase not in {'body','footer'} or type(off)is not int or type(n)is not int or n<0 or off<0 or off+n>expected['bytes'] or len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest):
                    raise ValueError('A61_REAL_RANGE_RECEIPT')
                if phase=='body' and not any(a<=off and off+n<=b for a,b in merged):
                    raise ValueError('A61_REAL_BODY_RANGE_DRIFT')
                phases[phase]+=n
        if seen!=set(parts) or selected!=counts['selected'] or decoded!=counts['decoded'] or any(phases[k]!=counts[k] for k in ('footer','body')):
            raise ValueError('A61_REAL_MISSING_PART_OR_ACCOUNT_MISMATCH')

    def real_completion(self,ledger,completion,table_digest,expected_run_id):
        # Adoption content comes only from a pinned, separately reviewed dependency,
        # and is intentionally absent in the current candidate.
        producer=json.loads(self.buffers['active_real_projection_adoption'])
        if producer['producer_manifest_sha256']!=self.pins['a63_manifest']['sha256'] or producer['projection_code_sha256']!=self.pins['a63_projection.py']['sha256']:
            raise ValueError('EXACT_A63_PRODUCER_ADOPTION_REQUIRED')
        verify_completion(ledger,completion,producer['producer_manifest_sha256'],
                          self.pins['a60_first61_exact_price_readset.json']['sha256'],
                          table_digest,self.mod.hash_object,expected_run_id=expected_run_id)

    def prepare(self,table,ledger,reference_payload,*,completion=None,expected_run_id=None):
        """Bind a completed upstream projection, with no project data open."""
        if self.origin==REAL and 'active_real_projection_adoption' not in self.buffers:
            raise ValueError('REAL_PRODUCER_LIFECYCLE_ADOPTION_PENDING')
        self.typed_schema(table)
        self.read_ledger(ledger,table)
        table_digest=table_sha(table)
        if self.origin==REAL:
            self.real_completion(ledger,completion,table_digest,expected_run_id)
        elif completion is not None or expected_run_id is not None:
            raise ValueError('FIXTURE_CANNOT_USE_REAL_COMPLETION')
        if self.origin==REAL:
            sessions,refs=self.reference(reference_payload)
        else:
            if type(reference_payload)is not dict or set(reference_payload)!={'fixture_only','sessions','references'} or reference_payload['fixture_only'] is not True:
                raise ValueError('ARTIFICIAL_NATIVE_SHAPE_REFERENCE_ONLY')
            sessions,refs=deepcopy((reference_payload['sessions'],reference_payload['references']))
        if not 1<=len(sessions)<=MAX_SESSION_ROWS:
            raise ValueError('A60_SESSION_GRID_BUDGET')
        validated={source_day(c['date']):c for c in sessions}
        if len(validated)!=len(sessions) or [source_day(c['date']) for c in sessions]!=sorted(validated):
            raise ValueError('EXACT_SESSION_GRID_AXIS')
        for period,s in self.schedule.items():
            d=source_day(s['observation_endpoint'])
            if d not in validated or clock(validated[d]['input_ready_at'])!=clock(s['score_at']):
                raise ValueError('A60_ANCHOR_OBSERVATION_OR_CLOCK_DRIFT:'+period)
        records=self.typed_rows(table,validated)
        base=dict(version=VERSION,origin=self.origin,
                  calculation_code_sha256=self.code_hash,
                  a60_readset_sha256=self.pins['a60_first61_exact_price_readset.json']['sha256'],
                  a61_manifest_sha256=self.pins['a61_manifest']['sha256'],
                  a63_candidate_manifest_sha256=self.pins['a63_manifest']['sha256'],
                  a63_candidate_code_sha256=self.pins['a63_projection.py']['sha256'],
                  typed_projection_sha256=table_digest,projection_rows=table.num_rows,
                  completion_sha256=None if completion is None else self.mod.hash_object(completion),
                  read_ledger_sha256=self.mod.hash_object(ledger),
                  calendar_sha256=self.mod.hash_object(sessions),reference_sha256=self.mod.hash_object(refs),
                  reference_source_digests={k:v['sha256'] for k,v in self.reference_pins.items()} if self.origin==REAL else 'FIXTURE_ONLY',
                  assumed_model_id=MODE,actual_publication='UNKNOWN_NULL',
                  scope_sha256=self.mod.hash_object(self.scope_keys()),
                  source_contract_sha256=self.mod.hash_object(self.catalog))
        return Supply(self,base,sessions,refs,records)

    def scope_keys(self):
        return dict(schedules=self.schedule,keys=[list(k) for k in sorted(self.requests)])

    def typed_rows(self,table,sessions):
        groups=defaultdict(dict)
        ordinals=set()
        source=self.d['source']
        prefix=self.d['source_row_group_prefix']
        quality_masks=self.engine.code.month_plan['masks']
        latest=max(clock(s['score_at']) for s in self.schedule.values())
        for batch in table.to_batches(max_chunksize=4096):
            for r in batch.to_pylist():
                pid,d=r['native_security_id'],r['date']
                oid,rg,off=(r['parquet_physical_ordinal'],r['source_row_group'],r['source_row_offset'])
                if type(pid)is not int or pid not in self.selected or r['security_id']!='SHARADAR:'+str(pid) or r['native_key_state']!='EXACT_SNAPSHOT_JOIN':
                    raise ValueError('A61_EXACT_NATIVE_CLASS_JOIN')
                if type(d)is not date or not self.start<=d<=self.end or d not in sessions or d in groups[pid]:
                    raise ValueError('A61_PHYSICAL_DATE_DUPLICATE_OR_OUTSIDE_GRID')
                if any(x is None or type(x)is not int or x<0 for x in (oid,rg,off)) or r['source_row_id']!=oid or oid in ordinals:
                    raise ValueError('A61_EXACT_UNIQUE_PHYSICAL_LOCATOR')
                ordinals.add(oid)
                if self.origin==REAL:
                    if (r['source_snapshot_id'],r['source_file_id'])!=(source['source_snapshot_id'],source['source_file_id']):
                        raise ValueError('A61_FROZEN_SOURCE_SNAPSHOT')
                    if rg>=len(prefix) or oid!=prefix[rg]+off or oid>= (prefix[rg+1] if rg+1<len(prefix) else source['source_rows']):
                        raise ValueError('A61_FROZEN_SOURCE_ORDINAL_RANGE')
                elif any(not str(r[k]).startswith('SYNTHETIC_A61_') for k in ('source_snapshot_id','source_file_id')):
                    raise ValueError('A61_FIXTURE_PROVENANCE')
                if r['unit_version']!=self.d['unit_version'] or r['availability_model_id']!=MODE:
                    raise ValueError('A61_PRICE_SHARE_UNITS_AND_ASSUMED_CLOCK')
                ready=None if r['assumed_available_at'] is None else clock(r['assumed_available_at'])
                if ready is not None and (getattr(ready,'nanosecond',0) or ready.microsecond or ready<clock(sessions[d]['input_ready_at'])):
                    raise ValueError('A61_MODELED_AVAILABILITY_EARLY_OR_SUBSECOND')
                by_request=None if ready is None else ready<=latest
                if r['assumed_ready_by_request'] is not by_request:
                    raise ValueError('A61_MAX_LOAD_TIMING_FLAG_DRIFT')
                values={};quality={};observed_null=[]
                mask=r['field_issue_mask']
                if type(mask)is not int:
                    raise ValueError('A61_EXACT_FIELD_MASK')
                for field in FIELDS:
                    v=r[field]
                    q=r[field+'_purpose_quality_ready']
                    expected=(mask&quality_masks[field])==0
                    domain=None if v is None else math.isfinite(v) and (v>=0 if field=='volume' else v>0)
                    if q is not expected or r[field+'_domain_ready'] is not domain:
                        raise ValueError('A61_LEAF_MASK_OR_DOMAIN_DRIFT:'+field)
                    if v is None:
                        observed_null.append(field)
                    values[field]=v if v is not None and math.isfinite(v) else None
                    # NaN/inf stay auditable in the original typed projection. The kernel
                    # sees unavailable price with an explicit distinction from Arrow NULL.
                    quality[field]=q and (v is None or math.isfinite(v))
                sid=r['security_id']
                groups[pid][d]=dict(origin=self.origin,security_id=sid,date=d.isoformat(),present=True,
                    values=values,quality=quality,observed_null=observed_null,field_issue_mask=mask,
                    assumed_available_at=None if ready is None else ready.isoformat(),
                    actual_published_at=None,actual_available_at=None,
                    locator=f'{self.prefix}P:{rg}:{off}:{oid}')
        return groups


class Supply:
    def __init__(self,pilot,manifest,sessions,references,groups):
        self.pilot=pilot
        self._manifest=deepcopy(manifest)
        self._parts=(sessions,references,groups)
        self._parts_sha=self.fingerprint()

    def describe(self):
        return deepcopy(self._manifest)

    def fingerprint(self):
        sessions,refs,groups=self._parts
        m=self.pilot.mod
        typed_by_native={pid:m.hash_object({d.isoformat():r for d,r in seq.items()}) for pid,seq in groups.items()}
        return m.hash_object(dict(sessions=sessions,references=refs,groups=typed_by_native))

    def calculate(self,manifest):
        p=self.pilot
        if p.mod.hash_object(manifest)!=p.mod.hash_object(self._manifest) or self.fingerprint()!=self._parts_sha:
            raise ValueError('EXACT_BOUND_NATIVE_SUPPLY_MANIFEST')
        if p.code_hash!=self._manifest['calculation_code_sha256'] or p.mod.hash_object(p.scope_keys())!=self._manifest['scope_sha256'] or p.mod.hash_object(p.catalog)!=self._manifest['source_contract_sha256']:
            raise ValueError('A60_OUTPUT_SCOPE_OR_SOURCE_VERSION_DRIFT')
        sessions,refs,groups=self._parts
        output={}
        manifest_sha=p.mod.hash_object(manifest)
        by_security=defaultdict(lambda:defaultdict(list))
        for sid,pid,period,_ in sorted(p.requests):
            by_security[pid][sid].append(period)
        for pid,source_periods in sorted(by_security.items()):
            sid='SHARADAR:'+str(pid)
            # One native security is prepared at a time. Overlapping endpoints
            # reuse that security's daily/monthly indexes and HL prefix.
            own=groups.get(pid,{})
            rows=[]
            for c in sessions:
                d=source_day(c['date'])
                if d in own:
                    rows.append(own[d])
                else:
                    rows.append(dict(origin=p.origin,security_id=sid,date=c['date'],present=False,
                        values=dict.fromkeys(FIELDS),quality=dict.fromkeys(FIELDS,False),observed_null=[],field_issue_mask=0,
                        assumed_available_at=None,actual_published_at=None,actual_available_at=None,
                        locator=f'{p.prefix}ABSENT:{pid}:{c["date"]}'))
            context=p.engine.prepare(dict(origin=p.origin,snapshot=p.provenance+'STOCKS',
                calendar_id=p.provenance+'XNAS',ids=[sid],sessions=sessions,rows=rows,
                units=p.mod.FIELDS,reference=refs))
            month_refs={r['locator']:[d['locator'] for d in r['dependencies']]
                        for r in context.month_index.rows.values()}
            batched=defaultdict(list)
            for source,periods in source_periods.items():
                batched[tuple(sorted(periods))].append(source)
            for periods,sources in batched.items():
                schedules=[dict(p.schedule[per],output_ids=[sid]) for per in periods]
                scope=p.engine.bind(context,schedules,sources)
                for row in p.engine.calculate(context,scope):
                    key=(row['source_id'],pid,row['period_id'],row['component_id'])
                    if key not in p.requests or key in output:
                        raise ValueError('A60_EXTRA_OR_DUPLICATE_RESULT_KEY')
                    dependencies=row.get('dependency_locators')
                    derived={loc:month_refs[loc] for loc in dependencies if loc in month_refs} if isinstance(dependencies,list) else {}
                    row.update(native_security_id=pid,factor_input_origin=p.origin,physical_month_dependencies=derived,
                               typed_supply_manifest_hash=manifest_sha,
                               assumed_model_id=MODE,source_file_id=p.d['source']['source_file_id'] if p.origin==REAL else 'SYNTHETIC_A61_FILE',source_snapshot_id=(
                                    p.d['source']['source_snapshot_id'] if p.origin==REAL else 'SYNTHETIC_A61_SNAPSHOT'),
                               physical_locator_convention='P:original_source_rg:offset:ordinal; ABSENT has no physical row',
                               purpose='stage6_scoped_native_computation_correctness')
                    output[key]=row
        if output.keys()!=p.requests or self.fingerprint()!=self._parts_sha:
            raise ValueError('A60_EXPECTED987_KEYS_OR_INPUT_MUTATION')
        return [output[k] for k in sorted(output)]
