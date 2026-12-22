"""Bounded consumer for future A73 result parts. Importing this reads no payload."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import json
import math
import re
import struct

PHYSICAL={'facts','dictionaries','atoms','paths','derived','graphs','states'}
ACTUAL_NULL=('actual_published_at','actual_available_at')
FIELDS=('source_version','project_version','parameters','raw_kind','unit_basis')
JAN_SEMANTICS=('period_id','native_security_id','security_id','source_id','component_id',
               *FIELDS,'state','observation_endpoint','signal_available_at','qualification_model_clock',
               'latest_input_available_at','reason','held_reasons','known_null_reason','dependency_locators',
               'physical_month_dependencies','dependency_states',*ACTUAL_NULL)
CONTEXT=('scope_profile','kernel_scope_profile','prepared_context_hash','typed_supply_manifest_hash')


def require(yes,why):
    if not yes:
        raise ValueError(why)


def canonical(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def key(row):
    p,n,s,c=(row[k] for k in ('period_id','native_security_id','source_id','component_id'))
    require(re.fullmatch(r'2010(0[1-9]|1[0-2])',p) and type(n) is int and n>0 and
            type(s) is str and c=='raw' and row['security_id']==f'SHARADAR:{n}','EXACT_MONTH61_KEY')
    return p,n,s,c


def clock(x):
    if x is None:
        return None
    v=datetime.fromisoformat(x)
    require(v.utcoffset() is not None,'AWARE_CLOCK')
    return v.astimezone(timezone.utc)


def bits(value):
    if value is None:
        return None
    require(type(value) is float and math.isfinite(value),'EXACT_FINITE_FLOAT64')
    return struct.pack('>d',value).hex()


def ordered_wire(row):
    direct=row['dependency_locators']
    groups=row['physical_month_dependencies']
    require(isinstance(direct,(list,dict)) and isinstance(groups,dict),'DEPENDENCY_CONTAINER')
    pairs=list(direct.items()) if isinstance(direct,dict) else direct
    roots=list(direct.values()) if isinstance(direct,dict) else direct
    require(all(type(s) is str for s in roots) and set(groups)<=set(roots)
            and all(type(v) is list and all(type(s) is str for s in v) for v in groups.values()),
            'DEPENDENCY_LEAF_SHAPE')
    # canonical JSON sorting must not erase dictionary insertion order here.
    return [type(direct).__name__,pairs,list(groups.items()),row.get('dependency_states')]


def fingerprint(row):
    return sha256(canonical(row)).hexdigest(),sha256(canonical(ordered_wire(row))).hexdigest(),bits(row['raw_value'])


class Budget:
    """For independently bound paths. Logical Arrow, encoded and control counted separately."""
    def __init__(self, approved, caps):
        self.approved={Path(x['path']):x for x in approved}
        require(len(self.approved)==len(approved) and all(p.is_absolute() for p in self.approved),'EXACT_UNIQUE_PINS')
        self.caps=caps
        self.used=Counter()
        self.opens=[]

    def get(self, p, role):
        p=Path(p)
        record=self.approved.get(p)
        require(record is not None and p.resolve()==p and record['role']==role,'UNLISTED_COMPARISON_INPUT')
        require(p not in self.opens,'REPEATED_PHYSICAL_OUTPUT_OPEN')
        n=record['bytes']
        require(type(n) is int and n>0 and n==p.stat().st_size and self.used[role]+n<=self.caps[role],
                'PREFLIGHT_COMPARISON_READ_SIZE')
        self.opens.append(p)
        b=p.read_bytes()
        self.used[role]+=len(b)
        require(len(b)==n and sha256(b).hexdigest()==record['sha256'],'FROZEN_COMPARISON_INPUT_DRIFT')
        return b

    def arrow(self,n):
        self.used['arrow']+=n
        require(self.used['arrow']<=self.caps['arrow'],'COMPARISON_ARROW_CAP')


def decode_part(commit, directory, run_root, codec, geometry, reader, sidecars, expected_keys, origin):
    """Decode the existing A71 format from each verified bytes buffer."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    def exact_table(ref,kind,root,role):
        path=Path(ref['path'])
        require(path.parent==root and reader.approved.get(path,{}).get('sha256')==ref['sha256']
                and reader.approved.get(path,{}).get('bytes')==ref['bytes'],'COMMIT_FILE_PIN')
        b=reader.get(path,role)
        table=pq.ParquetFile(pa.BufferReader(b)).read(use_threads=False)
        reader.arrow(table.nbytes)
        require(table.schema.equals(codec.SCHEMAS[kind],check_metadata=True),'EXACT_CODEC_SCHEMA')
        return table.to_pylist()

    require(set(commit['files'])==PHYSICAL and bool(commit['coordinate_pins']) and
            commit['complete_wire_match'] is True and commit['result_origin']==origin
            and 0<commit['keys']<=2048,'REQUIRED_COMMIT_MEMBERS_AND_ORIGIN')
    decoded={}
    for kind,ref in commit['files'].items():
        require(Path(ref['path']).name==kind+'.parquet','EXACT_MEMBER_NAME')
        decoded[kind]=exact_table(ref,kind,directory,'current_payload')
    coord=[]
    referenced=set()
    for r in commit['coordinate_pins']:
        p=Path(r['path'])
        n=int(p.stem)
        require(n not in referenced and p.parent==run_root/'native_coordinates','EXACT_NATIVE_SIDECAR')
        referenced.add(n)
        if p not in sidecars:
            rows=exact_table(r,'coordinates',run_root/'native_coordinates','current_payload')
            require(all(x['native']==n for x in rows),'EXACT_NATIVE_SIDECAR_IDS')
            sidecars[p]=(r['sha256'],r['bytes'],rows)
        d,s,rows=sidecars[p]
        require((d,s)==(r['sha256'],r['bytes']),'REUSED_SIDECAR_PIN_DRIFT')
        coord.extend(rows)
    require(referenced=={k[1] for k in expected_keys},'COMPLETE_NATIVE_SIDECAR_BINDING')
    d=codec.Decoder(dict(coordinates=coord,**decoded),geometry)
    expected=set(expected_keys)
    found=set()
    h=sha256()
    rows=[]
    try:
        for r in d.rows():
            k=key(r)
            require(k in expected and k not in found,'CODEC_DERIVED_KEY_DUPLICATE_OR_SCOPE')
            found.add(k)
            h.update(canonical(r)+b'\n')
            rows.append(r)
        require(found==expected and len(found)==commit['keys'] and
                sha256(canonical(sorted(found))).hexdigest()==commit['key_sha256'] and
                h.hexdigest()==commit['plain_sha256'],'EXACT_COMMITTED_ROW_BYTES_AND_AXIS')
    finally:
        d.path.cache_clear()
        d.graph.cache_clear()
        d.state_list.cache_clear()
    return rows


class ResultComparison:
    def __init__(self,keys, axes, contracts, *, origin, run_identity):
        self.keys=set(map(tuple,keys))
        self.axes=axes
        self.contracts=contracts
        self.origin=origin
        self.run_id=run_identity
        self.fingerprints={}
        self.states=Counter()

    def add(self,row):
        k=key(row)
        require(k in self.keys and k not in self.fingerprints,'DUPLICATE_OR_OUT_OF_SCOPE_FULL_KEY')
        contract=self.contracts[k[2]]
        require(all(row[f]==contract[f if f!='unit_basis' else 'unit'] for f in FIELDS if f!='raw_kind')
                and row['raw_kind']=='float64','EXACT_UNIT_SOURCE_PROJECT_PARAMETERS')
        axis=self.axes[k[0]]
        signal=clock(row['signal_available_at'])
        latest=clock(row['latest_input_available_at'])
        require(row['origin']==row['factor_input_origin']==self.origin and row['typed_supply_manifest_hash']==self.run_id
                and all(row[a] is None for a in ACTUAL_NULL) and row['score'] is None,'OUTPUT_TYPED_ORIGIN_OR_CLOCK')
        require(row['observation_endpoint']==axis['observation_endpoint'] and signal==clock(axis['score_at'])==
                clock(row['qualification_model_clock']) and (latest is None or latest<=signal),'OUTPUT_FORMAL_CLOCK')
        v=row['raw_value']
        require((row['state']=='FINITE' and bits(v) is not None) or
                (row['state'] in {'HELD','SOURCE_NULL'} and v is None),'RAW_STATUS_AND_NULL')
        if 'raw' in row:
            require(bits(v)==bits(row['raw']),'RAW_ALIAS_BITS')
        self.fingerprints[k]=fingerprint(row)
        self.states[row['state']]+=1

    def verify_complete(self):
        require(self.fingerprints.keys()==self.keys,'EXACT_FULL_OUTPUT_SET')

    def recover(self,other):
        self.verify_complete()
        other.verify_complete()
        require(self.run_id==other.run_id and self.keys==other.keys,'SAME_RUN_AND_KEYS_REQUIRED')
        return {k:[label for i,label in enumerate(('canonical_row','ordered_leaf_wire','raw_float64_bits'))
                    if pair[i]!=other.fingerprints[k][i]]
                for k,pair in self.fingerprints.items() if pair!=other.fingerprints[k]}


def old_jan_projection(row):
    result={f:row[f] for f in JAN_SEMANTICS if f in row}
    result['raw_float64_bits']=bits(row['raw_value'])
    result['ordered_dependency_digest']=sha256(canonical(ordered_wire(row))).hexdigest()
    provenance={f:row.get(f) for f in CONTEXT}
    return result,provenance


def compare_january(current,old,expected_keys):
    exact=set(map(tuple,expected_keys))
    required=lambda d:set(d)==exact and all(k[0]=='201001' for k in d)
    require(required(current) and required(old),'EXACT_JAN_INTERSECTION_KEYS')
    changed=Counter()
    differences={}
    for k in sorted(exact):
        a,actual_scope=old_jan_projection(current[k])
        b,old_scope=old_jan_projection(old[k])
        for name in CONTEXT:
            if old_scope[name]!=actual_scope[name]:
                changed[name]+=1
        bad=[f for f in a.keys()|b.keys() if f not in a or f not in b or canonical(a[f])!=canonical(b[f])]
        if bad:
            differences[k]=sorted(bad)
    return differences,dict(changed)


def sampled_comparison(rows, frozen_expected, index, nodes, source, identity, core):
    """Reuse pinned C78 independent tolerances, leaves and exact source contracts."""
    wanted={tuple(e['key']):e for e in frozen_expected}
    require(len(wanted)==1464,'EXACT_B65_PREREGISTERED_EXPECTATION_CARDINALITY')
    used=set()
    differences={}
    for r in rows:
        k=key(r)
        if k not in wanted:
            continue
        require(k not in used,'REPEATED_B65_SAMPLE')
        e=wanted[k]
        core.check_expected(e)
        keys,detail=core.compare_row(r,e,index,nodes,source,identity)
        if keys:
            differences[k]=dict(fields=keys,details=detail)
        used.add(k)
    require(used==wanted.keys(),'B65_NUMERIC_COMPARISON_COMPLETE')
    return differences
