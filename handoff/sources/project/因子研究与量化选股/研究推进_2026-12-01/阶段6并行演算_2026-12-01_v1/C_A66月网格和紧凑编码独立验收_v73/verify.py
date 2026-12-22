"""Compare actual B53 accepted sample rows to the whole A66 V4 layer, independently."""
from bisect import bisect_right
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
from itertools import accumulate
from pathlib import Path
from types import ModuleType
import gzip
import json
import os
import resource
import struct
import sys
import time
import traceback
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
PROJECT=NUM.parents[1]
A=NUM/'A_正式月度61网格与列式原型_v66'
B=NUM/'B_首批61跨日期真实公式试点_v53'
CTL=PROJECT/'中控/新中控接手_2026-12-01'
A_SHA='ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28'
B_SHA='516c1a5077a92daf54de7748e4e3f990ff1b8e3488bd17bcaa26ed1e068c52bd'
ACCEPT='61595758c38d92da92aec6ebdebab26b18951b474c569fb2cd7c88ce598508da'
PARTS_EXPECT={'facts','sources','reasons','scopes','roots','ref_names','atoms','chunks','derived_months'}
FIELDS=('high','low','close','closeadj','closeunadj','volume')
CHECKS, IO, DETAILS={},[],{}
OPEN=set()
CONTROL_BYTES=0
AP={}
BP={}
CONTRACT=('source_id','source_version','project_version','parameters','component_id','raw_kind','unit_basis',
          'input_role_units','input_basis','reference_vintage','FF3_is_boolean_only','RF_role')
REASONS=('reason','status','held_reasons','known_null_reason')
SCOPE=('origin','factor_input_origin','assumed_model_id','source_file_id',
       'source_snapshot_id','physical_locator_convention','purpose')
CLOCKS=('latest_input_available_at','signal_available_at','actual_published_at','actual_available_at')
STATE=('FINITE','SOURCE_NULL','HELD')
KEY=('source_id','native_security_id','period_id','component_id')
PERIODS=[f'{y}{m:02d}' for y in range(2010,2026) for m in range(1,13)]
ATTEMPT=os.environ.get('C73_ATTEMPT','')


def mark(n,ok,evidence=None):
    CHECKS[n]=dict(ok=bool(ok),evidence=evidence)


def canon(v):
    return json.dumps(v,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def hash_(raw):return sha256(raw).hexdigest()


def read(path,pin,role):
    global CONTROL_BYTES
    p=Path(path).resolve()
    if p in OPEN:raise ValueError('C73_NO_SECOND_OPEN:'+str(p))
    length=p.stat().st_size
    sha=pin if type(pin)is str else pin['sha256']
    expected_n=length if type(pin)is str else pin['bytes']
    if length!=expected_n or CONTROL_BYTES+length>64*2**20:
        raise ValueError('C73_FILE_OR_TOTAL_CAP:'+str(p))
    pre=p.stat()
    if isinstance(pin,dict) and 'path' in pin and Path(pin['path']).is_absolute():
        assert Path(pin['path']).resolve()==p
    b=p.read_bytes()
    post=p.stat()
    assert (pre.st_ino,pre.st_mtime_ns,pre.st_size)==(post.st_ino,post.st_mtime_ns,post.st_size)
    assert len(b)==expected_n and hash_(b)==sha,p
    CONTROL_BYTES+=len(b)
    OPEN.add(p)
    IO.append(dict(role=role,path=str(p),bytes=len(b),sha256=sha))
    return b


def aa(name,role='control'):
    return read(A/name,AP[name],role)


def bb(name,role='control'):
    return read(B/name,BP[name],role)


def dt(s):
    if s is None:return None
    t=datetime.fromisoformat(s)
    assert t.utcoffset() is not None
    return t.astimezone(timezone.utc)


def format_dt(x):
    return x.isoformat() if x is not None else None


def start_inputs():
    AP.update({x['relative_path']:x for x in json.loads(read(A/'delivery_manifest.json',A_SHA,'control'))['files']})
    BP.update({x['relative_path']:x for x in json.loads(read(B/'delivery_manifest.json',B_SHA,'control'))['files']})
    mark('A66_66_frozen_member_sizes',len(AP)==66 and all((A/k).stat().st_size==v['bytes'] for k,v in AP.items()))
    receipt=json.loads(read(CTL/'B53首批61真实计算独立中控验收_v1.json',ACCEPT,'control'))
    assert receipt['producer_manifest']==B_SHA and receipt['keys']==987 and receipt['mismatches']==0
    comparison=json.loads(aa('codec_result.json'))
    sorted_parts=json.loads(aa('sorted_codec_result.json'))
    return receipt,comparison,sorted_parts


def qual():
    started=time.monotonic()
    grid=json.loads(aa('qualification_grid.json'))
    with np.load(BytesIO(aa('eligibility_axes.npz','owned_bitmap')),allow_pickle=False) as data:
        ids=data['ids'].tolist()
        assert len(ids)==21052 and len(set(ids))==len(ids) and ids==sorted(ids) and all(type(x)is int and x>0 for x in ids)
        assert data['periods'].tolist()==PERIODS

        def membership(field):
            values=data[field]
            assert values.dtype==np.uint8 and values.shape==(192,(len(ids)+7)//8)
            bits=np.unpackbits(values,axis=1,bitorder='little')
            assert not bits[:,len(ids):].any()
            return [set(ids[j] for j in np.flatnonzero(row[:len(ids)])) for row in bits]

        me=membership('month_end_eligible')
        ne=membership('next_session_eligible')
        mu=membership('month_end_unknown')
        nu=membership('next_session_unknown')
        mp=membership('month_end_paired')
        npair=membership('next_session_paired')
        trans=membership('next_session_transition')
    sums=Counter()
    per=[]
    same_count=[]
    clocks=[]
    bad=[]
    ny=ZoneInfo('America/New_York')
    for i,p in enumerate(PERIODS):
        cur=grid['periods'][i]
        assert cur['period']==p
        a=ne[i]-me[i]
        r=me[i]-ne[i]
        if len(a)==len(r) and a:same_count.append(p)
        c=dict(period_id=p,month_end=len(me[i]),next_session=len(ne[i]),added=sorted(a),removed=sorted(r))
        per.append(c)
        sums.update(month_end=len(me[i]),next_session=len(ne[i]),added=len(a),removed=len(r),
                    day_unknown=len(nu[i]),paired=len(ne[i]&npair[i]),unpaired=len(ne[i]-npair[i]),
                    transitions=len(ne[i]&trans[i]))
        for side,arr,unknown,paired in [('canonical',me,mu,mp),('next_session',ne,nu,npair)]:
            declared=cur[side]
            if (declared['eligible'],declared['unknown'],declared['cond_paired_history_eligible'],
                declared['cond_no_paired_history_eligible'])!=(len(arr[i]),len(unknown[i]),len(arr[i]&paired[i]),len(arr[i]-paired[i])) or arr[i]&unknown[i]:
                bad.append((p,side))
        if cur['expected_keys']!={'MONTH56':56*len(ne[i]),'REFERENCE5':5*len(ne[i]),'first61':61*len(ne[i])}:
            bad.append((p,'keys'))
        if cur['membership_changes']!={'added':len(a),'removed':len(r)}:
            bad.append((p,'membership'))
        nominal=dt(cur['B53_like_score_at'])
        qualified=dt(cur['stored_delayed_key_clock'])
        same=(nominal.astimezone(ny).date()==qualified.astimezone(ny).date()==
              datetime.fromisoformat(cur['next_session_decision_date']).date())
        clocks.append(dict(period_id=p,score=nominal.isoformat(),stored=qualified.isoformat(),
                           same_NY_effective_date=same,qual_minus_score_seconds=(qualified-nominal).total_seconds()))
    eligible_ids={pid for x in ne for pid in x}
    month_ids={pid for x in me for pid in x}
    expected=dict(month_end=489882,next_session=489677,added=201,removed=406,day_unknown=68304,paired=159545,
                  unpaired=330132,transitions=1019)
    mark('all_192_months_grid_and_every_count_from_bitmaps',not bad and dict(sums)==expected and len(eligible_ids)==6075
         and len(month_ids)==6077 and len(same_count)==24 and sums['next_session']*61==29870297
         and grid['strict_PIT'] is False,
         dict(counts=dict(sums),next_session_distinct_native=len(eligible_ids),
              monthend_distinct_native=len(month_ids),errors=bad,unchanged_counts_changed_membership=same_count))
    mark('all_192_same_NY_date_but_qualification_clock_is_later',len(clocks)==192 and all(
        c['same_NY_effective_date'] and c['qual_minus_score_seconds']==1 for c in clocks))
    save('eligibility_reconstruction.json',dict(periods=per,clocks=clocks,
            research_profile='NY_EFFECTIVE_DATE_CONDITIONAL_ONLY',exact_available_by_score_proven=False))
    DETAILS['eligibility_wall_s']=time.monotonic()-started
    return dict(zip(PERIODS,ne)),{r['period']:r for r in grid['periods']}


def unpack_atom_table(rows,starts,n):
    out=[]
    last=0
    seen_literal=False
    prior_literal=None
    for p in rows:
        x,lit=p['packed_quote_leaf'],p['literal']
        assert (x is None)!=(lit is None)
        if x is None:
            assert isinstance(lit,str) and (prior_literal is None or prior_literal<lit)
            prior_literal=lit
            seen_literal=True
            out.append(lit)
            continue
        assert not seen_literal and x>=0 and (not out or x>0)
        last+=x
        ordinal,field=divmod(last,len(FIELDS))
        assert ordinal<n
        rg=bisect_right(starts,ordinal)-1
        assert rg>=0
        out.append(f'A61_REAL:P:{rg}:{ordinal-starts[rg]}:{ordinal}:{FIELDS[field]}')
    assert len(out)==len(set(out))
    return out


def read_layer(report):
    start=time.monotonic()
    old,new=report['inherited_parts'],report['new_parts']
    assert set(old)=={'facts','sources','reasons','scopes','roots','ref_names'}
    assert set(new)=={'atoms','chunks','derived_months'}
    assert set(old)|set(new)==PARTS_EXPECT
    db={}
    total=0
    for name,p in {**old,**new}.items():
        path=Path(p['path'])
        mp=AP[str(path.relative_to(A))]
        assert p['sha256']==mp['sha256'] and p['bytes']==mp['bytes']
        b=read(path,p,'owned_v4_part')
        t=pq.read_table(pa.BufferReader(b),use_threads=False)
        assert t.num_rows==p['rows']
        db[name]=t.to_pylist()
        total+=len(b)
    descriptor=report['descriptor_pin']
    desc=json.loads(read(descriptor['path'],descriptor,'control'))
    starts=desc['source_row_group_prefix']
    limit=desc['source']['source_rows']
    assert starts[0]==0 and starts==sorted(set(starts)) and starts[-1] in range(1,limit+1)
    if starts[-1]==limit:starts=starts[:-1]
    assert len(starts)==desc['source']['source_row_groups']
    db['atoms']=unpack_atom_table(db['atoms'],starts,limit)
    db['chunks']=[(tuple(accumulate(r['delta_atoms'])),tuple(accumulate(r['delta_names']))) for r in db['chunks']]
    scope=[json.loads(k['scope_json']) for k in db['scopes']]
    mark('full_V4_nine_effective_files_339639_one_quote_namespace',
         total==339639==report['effective_layered_part_bytes'] and len(scope)==1
         and scope[0]['source_file_id']==desc['source']['source_file_id'],
         {'parts':sorted(db),'effective_bytes':total,'scope_file_id':scope[0].get('source_file_id'),'footer_rg_count':len(starts)})
    db['scopes']=scope
    db['reasons']=[json.loads(r['reason_json']) for r in db['reasons']]
    db['sources']=[json.loads(r['contract_json']) for r in db['sources']]
    db['ref_names']=[r['ref_name'] for r in db['ref_names']]
    DETAILS['owned_v4_decode_s']=time.monotonic()-start
    return db,total


def index(a,i):
    assert type(i)is int and 0<=i<len(a)
    return a[i]


def trace(db,rootnum):
    root=index(db['roots'],rootnum)
    blocks=[index(db['chunks'],i) for i in root['chunks']]
    loc=[index(db['atoms'],i) for path,_ in blocks for i in path]
    if root['is_ref_map']:
        names=[index(db['ref_names'],i) for _,part in blocks for i in part]
        assert len(set(names))==len(loc)==len(names)
        direct=dict(zip(names,loc,strict=True))
    else:
        assert all(not names for _,names in blocks)
        direct=loc
    groups={}
    for j in root['derived_groups']:
        g=index(db['derived_months'],j)
        label=index(db['atoms'],g['derived'])
        assert label not in groups and label in loc
        groups[label]=[index(db['atoms'],k) for k in g['children']]
        assert groups[label]
    return direct,groups


def bits(x):
    return None if x is None else struct.pack('>d',x).hex()


def rebuild(db,row):
    direct,groups=trace(db,row['dependencies'])
    pid=row['native_id']
    return dict(contract=index(db['sources'],row['source']),reason=index(db['reasons'],row['reason']),
        scope=index(db['scopes'],row['scope']),security_id=f'SHARADAR:{pid}',native_security_id=pid,period_id=str(row['period']),
        observation_endpoint=row['endpoint'].isoformat(),state=index(STATE,row['state']),raw64=bits(row['raw']),
        clocks=dict(zip(CLOCKS,map(format_dt,(row['latest_clock'],row['signal_clock'],
                                              row['actual_published_at'],row['actual_available_at'])))),
        dependency_locators=direct,physical_month_dependencies=groups)


def attrs(r,fields):
    return {k:r[k] for k in fields if k in r}


def expected_row(r):
    return dict(contract=attrs(r,CONTRACT),reason=attrs(r,REASONS),scope=attrs(r,SCOPE),security_id=r['security_id'],
        native_security_id=r['native_security_id'],period_id=r['period_id'],observation_endpoint=r['observation_endpoint'],
        state=r['state'],raw64=bits(r['raw_value']),clocks={k:format_dt(dt(r[k])) for k in CLOCKS},
        dependency_locators=r['dependency_locators'],physical_month_dependencies=r['physical_month_dependencies'])


def expanded(row):
    d=row['dependency_locators']
    groups=row['physical_month_dependencies']
    return [leaf for token in (d.values() if type(d)is dict else d) for leaf in groups.get(token,[token])]


def key(r):
    c=r['contract']
    return c['source_id'],r['native_security_id'],r['period_id'],c['component_id']


def report_matches(db,stats,receipt,eligibility,grid):
    t=time.monotonic()
    recovered={}
    for fact in db['facts']:
        r=rebuild(db,fact)
        k=key(r)
        assert k not in recovered
        recovered[k]=r
    assert len(recovered)==987
    b_run=json.loads(bb('computed_pilot_v1/result_manifest.json'))
    assert b_run['actual_keys']==987 and [v['batch'] for v in b_run['parts']]==receipt['anchors']
    states=Counter()
    problems=[]
    fields=Counter()
    observations=Counter()
    byperiod={}
    expected=set()
    canonical_path=HERE/(ATTEMPT+'recovered_core.jsonl.gz')
    with canonical_path.open('xb') as outfile,gzip.GzipFile(filename='',fileobj=outfile,mode='wb',mtime=0,compresslevel=6) as sink:
        for part in b_run['parts']:
            per=part['batch']
            assert json.loads(bb(f'computed_pilot_v1/{per}.commit.json'))==part
            rel='computed_pilot_v1/'+part['path']
            mp=BP[rel]
            assert mp['sha256']==part['compressed_sha256'] and mp['bytes']==part['compressed_bytes']
            raw=bb(rel,'accepted_B53_body')
            plain=sha256()
            count=0
            n_bytes=0
            order=[]
            with gzip.GzipFile(fileobj=BytesIO(raw),mode='rb') as f:
                for line in f:
                    count+=1
                    n_bytes+=len(line)
                    assert n_bytes<=part['plain_bytes']
                    plain.update(line)
                    old=json.loads(line)
                    r=expected_row(old)
                    k=tuple(old[s] for s in KEY)
                    assert k==key(r) and k not in expected and k in recovered
                    expected.add(k)
                    order.append(k)
                    new=recovered[k]
                    errors=[a for a in new if new[a]!=r[a]]
                    states[old['state']]+=1
                    q,s=expanded(r),expanded(new)
                    if s!=q:errors+=['expanded_leaf_order']
                    for role in ('dependency_locators','physical_month_dependencies'):
                        a,b=r[role],new[role]
                        if isinstance(a,dict) and (not isinstance(b,dict) or list(a)!=list(b)):
                            errors+=['ordered_'+role]
                    if old.get('score') is not None:errors+=['implicit_null_score']
                    if old['native_security_id'] not in eligibility[per]:errors+=['eligibility']
                    if dt(old['signal_available_at'])!=dt(grid[per]['B53_like_score_at']):errors+=['B53_nominal_score_clock']
                    if old['actual_published_at'] is not None or old['actual_available_at'] is not None:errors+=['actual_clocks']
                    if new['clocks']['latest_input_available_at'] is not None and dt(new['clocks']['latest_input_available_at'])>dt(new['clocks']['signal_available_at']):
                        errors+=['required_clock_after_decision']
                    observations.update(global_rows=1,distinct_perrow_leaves=len(set(q)),ordered_occurrences=len(q),
                                        derived_map_rows=bool(r['physical_month_dependencies']),
                                        derived_map_groups=len(r['physical_month_dependencies']),explicit_score_fields=('score' in old))
                    if errors:problems.append(dict(key=k,differing_components=errors))
                    else:fields.update(list(new)+['expanded_leaf_order','ordered_maps','implicit_score_null'])
                    sink.write(canon(new)+b'\n')
            assert plain.hexdigest()==part['plain_sha256'] and n_bytes==part['plain_bytes'] and count==part['row_count']
            assert hash_(canon(order))==part['complete_keys_sha256']
            byperiod[per]=count
    mark('987_reconstructed_direct_fields_bit_patterns_clock_and_states',not problems and expected==set(recovered)
         and states==receipt['states'] and observations['distinct_perrow_leaves']==480974
         and observations['global_rows']==987 and len({k[0] for k in expected})==61,
         dict(errors=problems[:40],error_count=len(problems),counts=dict(observations),states=dict(states),
              fields_checked=dict(fields),period_counts=byperiod))
    f=canonical_path.stat().st_size
    mark('same_scope_deterministic_gzip_3077298_measured',f==stats['same_semantics_jsonl_gzip_bytes']==3077298,
         {'gzip_bytes':f,'combined_effective_v4_bytes':339639,'accepted_B53_source_bytes':sum(x['bytes'] for x in IO if x['role']=='accepted_B53_body')})
    DETAILS.update(b53_parse_direct_compare_gzip_writes_s=time.monotonic()-t,
        benchmark={'actual_recovered_gzip_bytes':f,'v4_effective_bytes':339639,'sample_keys':987,
                   'v4_bytes_per_key':339639/987,'gzip_bytes_per_key':f/987,
                   'capacity_scenario_bytes':339639*29870297/987,
                   'performance_verdict':'INCONCLUSIVE_FOR_SPEED_SINGLE_HOT_LOCAL_SAMPLE',
                   'no_full_pipeline_runtime_claim':True})


def module(name,file):
    m=ModuleType(name)
    m.__file__=str(A/file)
    sys.modules[name]=m
    exec(compile(aa(file),m.__file__,'exec'),vars(m))
    return m


def artificial():
    # Only existing small production primitives are executed here. Their full
    # input-opening main routines are never called.
    module('local_io','local_io.py')
    codec=module('compact_codec_v2','compact_codec_v2.py')
    physical=module('compact_physical_atoms','compact_physical_atoms.py')
    start=[0,3,6]
    sentinel=9
    at0='A61_REAL:P:0:2:2:closeadj'
    at1='A61_REAL:P:1:0:3:closeadj'
    at2='A61_REAL:P:2:2:8:volume'
    missing='A61_REAL:ABSENT:ARTIFICIAL:2099-01-04:close'
    unknown='C73_TEST_ONLY:UNKNOWN_QUALITY:open'
    literal='FF3:C73_ARTIFICIAL:2099-01-04'
    first='MONTH:C73:A'
    last='MONTH:C73:Z'
    repeated=[at2,at0,at2,at1,missing,unknown,literal]*20 + [first,last]
    cases=[
      ([],{}),
      (repeated,{first:[at2,at1,at2],last:[at1,at0]}),
      ({'z_match':at2,'a_gap':missing,'q_unknown':unknown,'b_match':at0},{}),
      ([first,last],{last:[at1,at0],first:[at2,at1,at2]}),
    ]
    g=codec.Codec()
    rid=[g.graph(dict(dependency_locators=x,physical_month_dependencies=y)) for x,y in cases]
    records=g.records()
    packed=physical.compressed_atoms(records,start,sentinel)
    mark('actual_packer_lossless_cross_RG_literal_and_last_ordinal',physical.expand_atoms(packed,start,sentinel)==records['atoms'])
    order=sorted(range(len(packed)),key=lambda j:(packed[j]['packed_quote_leaf'] is None,
          packed[j]['packed_quote_leaf'] if packed[j]['packed_quote_leaf'] is not None else packed[j]['literal']))
    invert={j:k for k,j in enumerate(order)}
    last_value=0
    packed_delta=[]
    for j in order:
        value=packed[j]['packed_quote_leaf']
        if value is None:packed_delta.append(packed[j])
        else:
            packed_delta.append(dict(literal=None,packed_quote_leaf=value-last_value))
            last_value=value
    chunks=[dict(delta_atoms=physical.delta([invert[k] for k in c['atoms']]),delta_names=physical.delta(c['ref_names']))
            for c in records['chunks']]
    months=[dict(derived=invert[c['derived']],children=[invert[x] for x in c['children']])
            for c in records['derived_months']]

    def materialize(seq,schema):
        mem=pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(seq,schema=schema),mem,compression='zstd',compression_level=6)
        return pq.read_table(pa.BufferReader(mem.getvalue()),use_threads=False).to_pylist()

    encoded=materialize(packed_delta,physical.ATOMS)
    c=materialize(chunks,physical.CHUNKS)
    derived=materialize(months,codec.SCHEMAS['derived_months'])
    redo=dict(atoms=unpack_atom_table(encoded,start,sentinel),chunks=[
         (tuple(accumulate(r['delta_atoms'])),tuple(accumulate(r['delta_names']))) for r in c],
         derived_months=derived,roots=records['roots'],ref_names=[x['ref_name'] for x in records['ref_names']])
    actual=[trace(redo,i) for i in rid]
    mark('artificial_empty_reversed_duplicate_direct_and_group_children_survive_cross128',
         actual==cases and all(list(a)==list(b) for (a,_),(b,_) in zip(cases,actual) if isinstance(a,dict))
         and len(actual[1][0])>128 and [x for x in actual[1][1][first]].count(at2)==2)
    mark('artificial_noncanonical_group_key_order_normalized_explicitly',
         list(cases[-1][1])==[last,first] and list(actual[-1][1])==[first,last],
         {'B53_source_json':'canonical sorted map keys','noncanonical_artificial_insert_order_is_not_preserved':True,
          'ordered_child_vectors_preserved':True})

    floating=[None,-0.0,0.0,5e-324,-1.25,None]
    typed=[dict(raw=v,state=s) for s,v in zip((1,0,0,0,0,2),floating)]
    back=materialize(typed,pa.schema([('raw',pa.float64()),('state',pa.uint8())]))
    mark('artificial_known_gap_and_unknown_are_distinct_from_valid_signed_zero',
         [(r['state'],bits(r['raw'])) for r in back]==[(r['state'],bits(r['raw'])) for r in typed])
    errors=[]
    for path in ('A61_REAL:P:2:3:9:closeadj','A61_REAL:P:0:0:3:closeadj'):
        try:physical.compressed_atoms({'atoms':[{'locator':path}]},start,sentinel)
        except AssertionError:errors.append(path)
    mark('cross_RG_wrong_coordinates_and_total_rows_sentinel_refused',len(errors)==2,errors)
    noncanonical='A61_REAL:P:01:00:003:closeadj'
    trial=physical.compressed_atoms({'atoms':[{'locator':noncanonical}]},start,sentinel)
    restored=physical.expand_atoms(trial,start,sentinel)[0]['locator']
    mark('single_namespace_canonical_coordinate_assumption_visible',
        restored==at1 and restored!=noncanonical,
        {'noncanonical_A61_text_normalizes':True,'general_overlay_proven':False})
    # A separate synthetic literal survives, but this tuple cannot express two
    # vendor origins that intentionally reuse the very same canonical token.
    assert missing in redo['atoms'] and unknown in redo['atoms']
    DETAILS['artificial_boundary_scope']='Graph packing and Arrow typed shapes with fictitious coordinates; no factor calls.'


def save(name,value):
    with (HERE/(ATTEMPT+name)).open('x') as f:
        json.dump(value,f,indent=2,ensure_ascii=False,allow_nan=False)


if __name__=='__main__':
    started=time.monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    stage='before_body'
    try:
        pa.set_cpu_count(2)
        pa.set_io_thread_count(2)
        receipt,stats,layer=start_inputs()
        artificial()
        eligibility,grid=qual()
        db,size=read_layer(layer)
        stage='four_B53_parts'
        report_matches(db,stats,receipt,eligibility,grid)
    except Exception:DETAILS['exception']=traceback.format_exc()
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    failed=[n for n,s in CHECKS.items() if not s['ok']]
    code=2 if failed or 'exception' in DETAILS or rss>1024*2**20 else 0
    reads=Counter()
    for p in IO:reads[p['role']]+=p['bytes']
    result=dict(status='ISSUES' if code else 'PASS_LIMITED_A66_GRID_AND_V4_B53_SAMPLE',pid=os.getpid(),exit=code,
        checks=len(CHECKS),failures=failed,stage=stage,wall_s=time.monotonic()-started,peak_rss_bytes=rss,
        read_bytes=CONTROL_BYTES,reads_by_role=dict(reads),details=DETAILS,
        raw_quote_reads=0,source_qualification_reads=0,b51_reads=0,labels_or_effects=0,
        timezone_boundary='NY effective date only; A67 qualification score clock profile pending')
    save('result.json',result)
    save('checks.json',CHECKS)
    save('read_ledger.json',IO)
    print(json.dumps(result,ensure_ascii=False),flush=True)
    sys.exit(code)
