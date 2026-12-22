"""Independent and bounded actual A76 H1 decode and B65 sample comparison."""
from bisect import bisect_right
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
from itertools import accumulate
from pathlib import Path
from types import SimpleNamespace
import csv
import gzip
import json
import os
import re
import resource
import struct
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
A76=N/'A_首桶H1真实核算_v76'
B65=N/'B_首完整桶年独立核验准备_v65'
B68=N/'B_A75恢复与回执独立验收_v68'
A71=N/'A_月度61无损存储校准_v71'
PARSER=N/'C_市场日度公共输入支持核验_v1/public_support.py'
A76_SHA='061098e7a8580a55d8256af887226930733acff0b566b8c8c24c4dcef2ff37ea'
RESULT='fe4399cde1734c0f4fce2c3071f93f06b98f3678ee71d9a4395329e73e5e26bf'
AUTH='a9c2cd1db8898024ccbc541453a87e5b342f8c1b4e60c04ea7aa0185ce80c68e'
IDENT='f63f7ff7afa44f0f34f6ed62c72220eb19cb257e3c653df24e11535669c43d94'
B65_SHA='103f5a3a03d734057b3251997b6695b5acfde7e7aed1a696219d5337d0325b9e'
B68_SHA='dc9043b22c8730b8e5845be27efb6c903b0cbadbbae31900717c1242eabec262'
H1_SHA='be831d98c0c1f74ced8b9eab7b038e06290511869dede3c845aa17654c90776b'
MIB=1<<20
EPOCH=date(1970,1,1)
FIELDS=('high','low','close','closeadj','closeunadj','volume')
RTC={'source_file_id':'42675537fd7e0ea63f8d8c0b2461ddcd058e1ed8048a1abf4913de8afc6854af',
     'source_snapshot_id':'sharadar-full-history-2026-12-01-fixed-snapshot'}


def need(yes,reason):
    if not yes:raise ValueError(reason)

def digest(b):return sha256(b).hexdigest()

def wire(x):return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def rss():return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)

def load_module(name,path,raw):
    spec=spec_from_file_location(name,path)
    m=module_from_spec(spec)
    sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m


class Reader:
    """One actual read per adopted path, stat + SHA verified before decode."""
    def __init__(self):
        self.ledger=[]
        self.seen=set()
        self.bytes=Counter()
        self.current=None
    def get(self,path,expected,role='control'):
        p=Path(path)
        need(p.is_absolute() and p.resolve()==p and p not in self.seen,'ONE_EXACT_CANONICAL_INPUT_READ:'+str(p))
        if self.current is not None and p.is_relative_to(self.current):
            need(role in ('current_payload','commit'),'ACTIVE_PRODUCT_PATH_ROLE')
            need(p.parent.name.startswith('H1_') or p.parent.name=='native_coordinates','ONLY_H1_OUTPUTS')
        elif role in ('current_payload','commit'):
            raise ValueError('UNLISTED_PRODUCTION_MEMBER')
        n=p.stat().st_size
        cap={'control':64*MIB,'public':MIB,'expected':16*MIB}[role] if role not in ('current_payload','commit') else 32*MIB
        size_lane='control' if role=='commit' else role
        cap=64*MIB if role=='commit' else cap
        need((isinstance(expected,str) or expected['bytes']==n) and self.bytes[size_lane]+n<=cap,'READ_BUDGET:'+str(p))
        before=p.stat()
        self.seen.add(p)
        self.bytes[size_lane]+=n
        raw=p.read_bytes()
        seen_hash=digest(raw)
        self.ledger.append(dict(path=str(p),bytes=len(raw),role=role,sha256=seen_hash,opens=1))
        after=p.stat()
        need(len(raw)==n and seen_hash==(expected if isinstance(expected,str) else expected['sha256']) and
             (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
             (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns),'FROZEN_INPUT_PIN:'+str(p))
        return raw
    def json(self,p,r,role='control'):return json.loads(self.get(p,r,role))
    def arrow(self,n):
        self.bytes['decoded_arrow']+=n
        need(self.bytes['decoded_arrow']<=128*MIB and rss()<1<<30,'ARROW_OR_RSS_LIMIT')


class AdoptedOutput:
    def __init__(self,reader,refs,commits):
        self.reader=reader
        self.approved={Path(x['path']):x for x in refs}
        self.commits={Path(c['path']):c for c in commits}
        need(len(self.approved)==183 and len(self.commits)==11,'EXACT_RESULT_INVENTORY')
    def get(self,path,role):
        p=Path(path)
        if role=='control':
            return self.reader.get(p,self.commits[p],'commit')
        return self.reader.get(p,self.approved[p],'current_payload')
    def arrow(self,n):self.reader.arrow(n)


def preflight(r):
    authority=r.json(CTL/'A76上半年真实产物清单核验与B69独验放行_v1.json',AUTH)
    need(authority['B69_independent_full_key_and_732numeric_comparison_released'] is True and authority['efficacy'] is False,
         'EXACT_B69_RELEASE')
    a=r.json(A76/'delivery_manifest.json',dict(bytes=1787,sha256=A76_SHA))
    expected={Path(x['path']).name:x for x in a['files']}
    p=expected['production_result.json']
    need(p['sha256']==RESULT and p['bytes']==67650,'EXACT_A76_PRODUCT_RECEIPT')
    product=r.json(A76/'production_result.json',p)
    ext=r.json(A76/'exit_receipt.json',expected['exit_receipt.json'])
    need(product['identity']==IDENT and product['h1_key_sha256']==H1_SHA and
         product['pid']==authority['native_pid']==15827 and product['native_exit']==authority['native_exit']==0
         and product['committed_keys']==18666 and len(product['committed_parts'])==11 and
         product['additional_phase_executed'] is False and product['no_effect_tests'],'EXACT_SCOPED_NATIVE_EXIT_AND_AXIS')
    need(15827 in ext.values() and 0 in ext.values(),'ACTUAL_EXIT_RECEIPT_PIN')
    scope=r.json(Path(product['plan']['path']),product['plan'])
    root=Path(product['run_path'])
    r.current=root
    all_pins={Path(x['path']):x for x in product['output_pins']}
    need(len(all_pins)==183 and sum(x['bytes'] for x in all_pins.values())==3903121
         and all(x.stat().st_size==p['bytes'] and x.is_relative_to(root) and
                 (x.parent.name=='native_coordinates' or (x.parent.parent==root/'committed' and re.fullmatch(r'H1_[0-9]{2}',x.parent.name)))
                 for x,p in all_pins.items()),'A76_ADOPTED_OUTPUT_PREFLIGHT')
    return product,scope,root,AdoptedOutput(r,product['output_pins'],[c['commit'] for c in product['committed_parts']])


def bootstrap(r):
    h=r.json(B68/'delivery_manifest.json',B68_SHA)
    f=next(x for x in h['files'] if x['relative_path']=='h1_compare.py')
    h1=load_module('_b69_b68_frozen_entry',B68/'h1_compare.py',r.get(B68/'h1_compare.py',f))
    b66,spec=h1.prepare_static()
    core=h1.independent_core()
    need(spec['full_sha256']==H1_SHA and len(spec['sample'])==732,'B65_H1_BOUND')
    a=r.json(A71/'delivery_manifest.json','1067f5c992ab73e9ada96838f188d56bae3d88b4bfe391d17c213183d9ee672a')
    own={x['relative_path']:x for x in a['files']}
    codec=load_module('_b69_a71_frozen_codec',A71/'codec.py',r.get(A71/'codec.py',own['codec.py']))
    geometry=r.json(A71/'pilot_v1/format_contract.json',own['pilot_v1/format_contract.json'])
    return h1,b66,spec,core,codec,geometry


def load_expectations(r,spec,core):
    mf=r.json(B65/'delivery_manifest.json',B65_SHA)
    pins={m['relative_path']:m for m in mf['files']}
    signed=r.json(B65/'expected_v1/oracle_receipt.json',pins['expected_v1/oracle_receipt.json'])
    inp=r.json(B65/'verified_input_v1/input_receipt.json',pins['verified_input_v1/input_receipt.json'])
    need(inp['status']=='PASS_INPUT_ONLY' and signed['keys']==1464 and signed['tolerance']=={'abs':1e-12,'rel':1e-10},
         'FROZEN_ORACLE_TOLERANCE')
    seq=r.get(Path(inp['sample']['path']),inp['sample'],'expected')
    pqf=pq.ParquetFile(pa.BufferReader(seq))
    cats=('native_security_id','date','source_namespace_id','carrier_row_group','carrier_row_offset',
          'carrier_physical_ordinal','original_row_group','original_row_offset','source_row_id','assumed_available_at')
    table=pqf.read(columns=list(cats),use_threads=False)
    r.arrow(table.nbytes)
    idx={}
    for x in table.to_pylist():
        k=(x['source_namespace_id'],x['carrier_physical_ordinal'])
        need(k not in idx,'FROZEN_EXPECTED_COORDS_UNIQUE')
        idx[k]=core.Coordinates(x['carrier_row_group'],x['carrier_row_offset'],x['original_row_group'],
               x['original_row_offset'],x['source_row_id'],x['native_security_id'],x['date'].isoformat(),
               x['assumed_available_at'].isoformat())
    lookup=core.Index(idx)
    rows={}
    for e,_ in core.lines(r.get(B65/'expected_v1/expected_rows.jsonl.gz',pins['expected_v1/expected_rows.jsonl.gz'],'expected')):
        k=tuple(e['key'])
        if k in spec['sample']:
            need(k not in rows,'B65_DUPLICATE_EXPECTED_H1_KEY')
            core.check_expected(e)
            rows[k]=e
    need(rows.keys()==spec['sample'],'PREDECLARED_B65_732')
    wanted={v['sha256'] for row in rows.values() for v in [row['direct_node'],*row['month_nodes'].values()]}
    nodes={}
    for record,_ in core.lines(r.get(B65/'expected_v1/dependency_nodes.jsonl.gz',pins['expected_v1/dependency_nodes.jsonl.gz'],'expected')):
        if record[0] in wanted:
            key,node=core.Node.parse(record,lookup)
            need(key not in nodes,'DUPLICATE_B65_DEP_NODE')
            nodes[key]=node
    need(nodes.keys()==wanted,'EXACT_B65_H1_EXPECTED_GRAPH')
    return signed['source_contracts'],inp,rows,nodes,lookup


def reference_models(reader,receipt):
    refs={k:reader.get(Path(v['path']),v,'public') for k,v in receipt['public_reference_checkpoints'].items()}
    need(sum(map(len,refs.values()))==301548,'EXACT_CACHED_PUBLIC_INPUTS')
    calendar=next(b for name,b in refs.items() if name.endswith('.gz'))
    raw=list(csv.DictReader(gzip.decompress(calendar).decode().splitlines()))
    dates=[(x['session_date'],datetime.fromisoformat(x['close'])) for x in raw]
    need([d for d,_ in dates]==sorted({d for d,_ in dates}) and all(t.utcoffset() is not None for _,t in dates),
         'CANONICAL_MODELED_XNAS_SESSIONS')
    next_close={d:ct for (d,_),(_,ct) in zip(dates,dates[1:])}
    month_close={d[:7]:ct for (d,_),(n,ct) in zip(dates,dates[1:]) if d[:7]!=n[:7]}
    parser=load_module('_b69_read_public_only',PARSER,reader.get(PARSER,'00d8ea03b0a6be3fd4af19df9cf0feb282b2b326064d0302167171c2d0988d88'))
    out={}
    for role,freq in [('FF3','daily'),('RF','monthly')]:
        content=next(b for name,b in refs.items() if name.endswith('.zip') and ('_daily_' in name)==(freq=='daily'))
        parsed=parser.read_public_archive(BytesIO(content),freq)
        need(parsed['columns']==['Mkt-RF','SMB','HML','RF'],'EXACT_PUBLIC_FF3_FAMILY')
        for k,row in parsed['rows'].items():
            m=k[:4]+'-'+k[4:6]
            if '1997-12'<=m<='2010-06':
                locator=f'A61_REAL:{role}:{parsed["member"]}:{row["source_line"]}'
                need(locator not in out and m in month_close,'ONE_PUBLIC_REF_MODEL_LOCATOR')
                out[locator]=(m,month_close[m])
    return next_close,month_close,out


def independent_codec(codec,counts):
    class Decoder(codec.Decoder):
        def rows(self):
            @lru_cache(maxsize=256)
            def graph_at(g):
                node=self.tables['graphs'][g]
                leaves,names=[],[]
                for ix in node['paths']:
                    path=self.tables['paths'][ix]
                    leaves.extend(self.atoms[pos] for pos in accumulate(path['atoms']))
                    names.extend(accumulate(path['names']))
                need((len(names)==len(leaves)) if node['map'] else not names,'INDEPENDENT_ORDERED_PATH_LAYOUT')
                direct=tuple(zip((self.books['ref_name'][i] for i in names),leaves,strict=True)) if node['map'] else tuple(leaves)
                derived=[]
                for ix in node['derived']:
                    item=self.tables['derived'][ix]
                    derived.append((self.atoms[item['month']],tuple(self.atoms[j] for j in accumulate(item['leaves']))))
                repeated=len(leaves)-len(set(leaves))+sum(len(v)-len(set(v)) for _,v in derived)
                return direct,tuple(derived),len(leaves)+sum(len(v) for _,v in derived),repeated
            try:
                for f,r in zip(self.tables['facts'],super().rows(),strict=True):
                    direct,derived,n,doubles=graph_at(f['root'])
                    dec=r['dependency_locators']
                    now=tuple(dec.items()) if isinstance(dec,dict) else tuple(dec)
                    m=tuple((k,tuple(v)) for k,v in r['physical_month_dependencies'].items())
                    need(direct==now and derived==m,'INDEPENDENT_ORDERED_GRAPH_LOSS')
                    bits=None if r['raw_value'] is None else struct.unpack('>Q',struct.pack('>d',r['raw_value']))[0]
                    need(bits==f['raw_bits'],'INDEPENDENT_FLOAT64_BITS')
                    if f['dependency_states'] is not None:
                        state=self.tables['states'][f['dependency_states']]
                        expected=[self.books['state_label'][ix] for ix,amount in zip(state['labels'],state['lengths'],strict=True)
                                  for _ in range(amount)]
                        need(r['dependency_states']==expected,'INDEPENDENT_STATE_RUN_SEQUENCE')
                    counts['typed_rows']+=1
                    counts['ordered_direct_and_derived_occurrences']+=n
                    counts['repeated_leaf_occurrences']+=doubles
                    counts['rows_with_repeated_leaves']+=bool(doubles)
                    counts['negative_zero']+=bits==1<<63
                    yield r
            finally:
                graph_at.cache_clear()
    return SimpleNamespace(Decoder=Decoder,SCHEMAS=codec.SCHEMAS)


class LeafClock:
    def __init__(self,geo,clock_models,b66):
        self.geo=geo
        self.ready,self.month,self.public=clock_models
        self.b66=b66
        self.coords={}
        self.native_dates=set()
        self.carrier=[row[0] for row in geo['carrier_ranges']['1']]
        self.original=geo['original_prefix']
        self.counts=Counter()

    def add(self,coord,n,cap):
        for x in coord:
            ns,c,o=x['namespace'],x['carrier'],x['original']
            d=(EPOCH+timedelta(days=x['date'])).isoformat()
            need(x['native']==n and ns==1 and d<=cap and (ns,c) not in self.coords and
                 (n,d) not in self.native_dates and 0<=o<self.geo['original_limit'],'EXACT_H1_SIDECAR_OWNER_AXIS')
            g=bisect_right(self.carrier,c)-1
            og=bisect_right(self.original,o)-1
            need(g>=0 and og>=0 and c-self.carrier[g]<self.geo['carrier_ranges']['1'][g][1],
                 'EXACT_PHYSICAL_CARRIER_ORDINAL')
            ready=self.ready[d]
            seconds,ns0=divmod(x['assumed_clock_ns'],10**9)
            need(ns0==0 and datetime.fromtimestamp(seconds,tz=timezone.utc)==ready,'NEXT_CLOSE_SIDECAR_CLOCK')
            self.coords[ns,c]=(g,c-self.carrier[g],og,o-self.original[og],o,n,d,ready)
            self.native_dates.add((n,d))
        self.counts['source_sidecar_coords']+=len(coord)

    @lru_cache(maxsize=131072)
    def lookup(self,leaf):
        if leaf.startswith('A61_REAL:P:'):
            a=leaf.split(':')
            need(len(a)==10 and a[-1] in FIELDS and all(re.fullmatch(r'0|[1-9][0-9]*',v) for v in a[2:9]),
                 'PHYSICAL_EXACT_LOCATOR_SYNTAX')
            ns,g,off,c,og,oo,o=map(int,a[2:9])
            v=self.coords.get((ns,c))
            need(v is not None and v[:5]==(g,off,og,oo,o),'ORIGINAL_VS_CARRIER_LOCATOR_MISMATCH:'+leaf)
            return 'physical',v[5],v[6],v[7]
        if leaf.startswith('A61_REAL:ABSENT:'):
            _,_,n,d,f=leaf.split(':')
            need((int(n),d) not in self.native_dates and f in FIELDS and d in self.ready,'FALSE_OR_MALFORMED_ABSENT_LEAF')
            return 'absent',int(n),d,self.ready[d]
        public=self.public.get(leaf)
        need(public is not None,'UNBOUND_PUBLIC_OR_LOGICAL_LEAF:'+leaf)
        return 'public',None,public[0],public[1]

    def audit(self,row):
        n=row['native_security_id']
        end=row['observation_endpoint']
        score=self.b66.clock(row['signal_available_at'])
        direct=row['dependency_locators']
        direct=list(direct.values()) if isinstance(direct,dict) else direct
        groups=row['physical_month_dependencies']
        need(set(groups)<=set(direct),'DERIVED_MONTH_WITHOUT_ROOT')
        latest=None
        for l in direct:
            if l in groups:
                q=re.fullmatch(r'A61_REAL_STOCKS:SHARADAR:([0-9]+):([0-9]{4}-[0-9]{2}):closeadj_return',l)
                need(q is not None and int(q[1])==n and q[2]<=end[:7] and groups[l], 'DERIVED_MONTH_EXACT_ID_OR_DATE')
                leaves=groups[l]
                self.counts['ordered_derived_roots']+=1
            else:
                leaves=(l,)
            for atom in leaves:
                kind,owner,d,t=self.lookup(atom)
                need((owner is None and d<=end[:7] or owner==n and d<=end)
                     and (l not in groups or kind!='public'),'WRONG_OWNER_DATE_OR_DERIVED_FIELD')
                need(t<=score,'LATER_LEAF_CLOCK:'+atom)
                latest=t if latest is None else max(latest,t)
                self.counts[kind+'_occurrences']+=1
        if row['source_id'] in {'JKP153:prc_highprc_252d','JKP153:rmax1_21d','JKP153:rmax5_21d','JKP153:rmax5_rvol_21d','JKP153:ami_126d'}:
            expected=self.month[end[:7]]
            need(self.b66.clock(row['research_use_not_before'])==expected,'MODELED_COMPLETED_RF_FF3_MONTH')
            latest=expected if latest is None else max(latest,expected)
            self.counts['explicit_completion_clock']+=1
        return latest


def save_json(name,x):
    b=wire(x)+b'\n'
    need(sum(f.stat().st_size for f in H.rglob('*') if f.is_file())+len(b)<=64*MIB,'B69_OUTPUT_CAP')
    with (H/name).open('xb') as out:out.write(b)


def audit_parts(reader,w,scope,root,result,b66,spec,core,codec,geo,contracts,expect,nodes,sample,clock_models):
    bytag={z['part']:z for z in result['committed_parts']}
    need(len(bytag)==11 and len(spec['full'])==scope['phase_keys']['H1']['keys']==18666
         and scope['phase_keys']['H1']['key_sha256']==H1_SHA,'EXACT_BOUND_H1_LEAF_SCOPE')
    recovery={n:max(scope['exact_scope']['scheduled_clocks'][p]['observation_endpoint']
                    for p,ids in scope['exact_scope']['membership'].items() if n in ids)
              for n in scope['exact_scope']['native_ids']}
    graph=b66.ResultComparison(spec['full'],spec['axes'],contracts,origin='REAL',run_identity=IDENT)
    wire_counts=Counter()
    reader_codec=independent_codec(codec,wire_counts)
    clocks=LeafClock(geo,clock_models,b66)
    checked=set()
    full=set()
    tested_native=set()
    statuses,expected_states,actual_sample_states=Counter(),Counter(),Counter()
    issues=[]
    sample_issue_count=Counter()
    diagnostics=[]
    evidence_parts=[]
    exact_sample_bits=0
    max_abs=None
    for nd in scope['phase_keys']['H1']['microbatches']:
        tag=f'H1_{nd["sequence"]:02d}'
        folder=root/'committed'/tag
        info=bytag[tag]
        commit=json.loads(w.get(folder/'commit.json','control'))
        need(commit['identity']==IDENT and commit['phase']=='H1' and commit['part']==tag and
             commit['commit_schema_version']=='A75_COMPLETE_NATIVE_MICROBATCH_CHECKPOINT_V2' and
             commit['commit_verifier_sha256']=='74db390804b63ea87801abf18edb460c1de1b9b060500960d82b7671b19b0696' and
             commit['checkpoint_launcher_sha256']=='e8c63db6cdd9bddde2cee4a516db67bf9f3503de5176b08bf48f95009af5bafa' and
             commit['codec_schema_version']==codec.VERSION and commit['no_intermediate_gzip'] is True and
             all(commit[k]==info[k] for k in ('keys','key_sha256','plain_sha256','states')),
             'A75_COMMITTED_H1_CODE_IDENTITY:'+tag)
        natives=set(nd['native_ids'])
        need(not tested_native.intersection(natives),'H1_KNOWN_CURRENT_NATIVE_MICROBATCH_OWNER')
        tested_native.update(natives)
        allowed_keys={k for k in spec['full'] if k[1] in natives}
        need(len(allowed_keys)==nd['keys']==commit['keys'] and digest(wire(sorted(allowed_keys)))==commit['key_sha256'],
             'C79_EXACT_INDEPENDENT_PART_KEYS:'+tag)
        sides={}
        # A75 result files are bound once by inventory and decoded from same bytes.
        output=b66.decode_part(commit,folder,root,reader_codec,geo,w,sides,allowed_keys,'REAL')
        note=Counter()
        for ref in commit['coordinate_pins']:
            path=Path(ref['path'])
            marker=json.loads(w.get(path.with_suffix('.json'),'current_payload'))
            need(marker==ref,'SHARED_NATIVE_COORDINATE_MARKER_PIN')
            i=int(path.stem)
            clocks.add(sides[path][2],i,recovery[i])
        for row in output:
            key=b66.key(row)
            need(key not in full,'GLOBAL_H1_DUPLICATE_DECODED_KEY')
            full.add(key)
            statuses[row['state']]+=1
            note[row['state']]+=1
            row_problems=[]
            try:
                graph.add(row)
                need(row['source_file_id']==RTC['source_file_id'] and row['source_snapshot_id']==RTC['source_snapshot_id'] and
                      row['scope_profile']==core.SCOPE and row['physical_locator_convention']==core.SUFFIX and
                      row['assumed_model_id']==core.MODE and row['qualification_model_id']==core.QUAL and
                      row['commit_schema_version']==commit['commit_schema_version'] and
                      all(row.get(f) is None for f in ['actual_published_available_at','actual_qualification_published_at',
                      'actual_historical_publication_at','actual_historical_available_at']),
                      'FORMAL_SOURCE_SNAPSHOT_AND_ACTUAL_NULL')
                spec0=contracts[row['source_id']]
                if row['source_id'] in core.RF_NAMES:
                    need(row.get('FF3_is_boolean_only') is True and
                         row.get('RF_role')=='JKP_FF_MONTHLY_DIV21_FALLBACK_VINTAGE_202609',
                         'PUBLIC_REFERENCE_ROLE_FLAGS')
                else:
                    need(row.get('input_role_units')==spec0['input_fields'],'EXACT_FROZEN_ROLE_UNITS')
            except (ValueError,KeyError,TypeError) as ex:
                row_problems.append({'type':'structure','cause':str(ex)})
            try:
                at=clocks.audit(row)
                actual=b66.clock(row['latest_input_available_at'])
                if actual!=at:
                    row_problems.append(dict(type='independent_max_clock',modeled=at.isoformat() if at else None,
                                              recorded=row['latest_input_available_at']))
            except (ValueError,KeyError,TypeError) as ex:
                row_problems.append({'type':'leaf_clock_or_locator','cause':str(ex)})
            if row_problems:
                issues.append(dict(key=key,issues=row_problems,status=row['state'],
                    endpoint=row['observation_endpoint'],source=row['source_id'],
                    latest=row['latest_input_available_at'],rejected_clock=row.get('rejected_future_dependency_clock'),
                    first_direct_leaf=next(iter(row['dependency_locators'].values() if isinstance(row['dependency_locators'],dict) else row['dependency_locators']),None),
                    direct_leaf_count=len(row['dependency_locators']),group_count=len(row['physical_month_dependencies'])))
            if key not in expect:
                continue
            exp=expect[key]
            need(key not in checked,'B65_SAMPLE_DUPLICATE')
            checked.add(key)
            actual_sample_states[row['state']]+=1
            expected_states[exp['state']]+=1
            if row['state']=='FINITE' and exp['state']=='FINITE':
                delta=abs(row['raw_value']-exp['raw_value'])
                exact_sample_bits+=b66.bits(row['raw_value'])==exp['raw_float64_bits']
                if max_abs is None or delta>max_abs['error']:
                    max_abs=dict(error=delta,key=key,actual=row['raw_value'],expected=exp['raw_value'])
            try:
                failed,detail=core.compare_row(row,exp,sample,nodes,RTC,IDENT)
            except (ValueError,KeyError,TypeError) as ex:
                failed=['B65_LEAF_COMPARE_EXCEPTION']
                detail={'cause':str(ex),'actual_independent_tolerance_match':core.numeric_equal(row['raw_value'],exp['raw_value'])}
            if failed:
                sample_issue_count.update(failed)
                entry=dict(key=key,fields=failed,details=detail,actual=row['raw_value'],expected=exp['raw_value'],
                    status=row['state'],expected_status=exp['state'],
                    expected_clock=exp['latest_input_available_at'],actual_clock=row['latest_input_available_at'],
                    physical_dependency_names=list(row['physical_month_dependencies'])[:4])
                diagnostics.append(entry)
        need(dict(note)==commit['states'],'PER_PART_ACTUAL_TYPED_STATE_COUNTER')
        evidence_parts.append(dict(part=tag,keys=len(allowed_keys),rows=len(output),states=dict(note),
                              exact_plain_wire_sha256=commit['plain_sha256'],locator_groups=len(sides),
                              numeric_samples=len(checked)))
        print(f'B69 {tag} rows={len(output)} sample_total={len(checked)} rss={rss()}',flush=True)
    need(full==spec['full'] and checked==spec['sample'] and wire_counts['typed_rows']==len(full),
         'FULL_H1_DECODING_AND_SAMPLED_KEY_FILL')
    need(dict(statuses)==result['actual_states'] and len(tested_native)==53,'SCOPED_OUTPUT_META_RECONCILED')
    need(len(w.approved.keys()&reader.seen)==183 and len(w.commits.keys()&reader.seen)==11
         and reader.bytes['current_payload']==3903121,'EXACT_183_OUTPUTS_AND_11_COMMITS_OPENED_ONCE')
    report=dict(
        status='H1_ACTUAL_INDEPENDENT_PASS' if not (issues or diagnostics) else 'H1_ACTUAL_INDEPENDENT_DIFFERENCES',
        all_keys=len(full),sample_keys=len(checked),all_states=dict(statuses),
        graph_add_valid_keys=len(graph.fingerprints),full_scope_sha256=H1_SHA,
        independent_ordered_wire=dict(wire_counts),physical_and_clock_audit=dict(clocks.counts),
        sample_core_field_differences=dict(sample_issue_count),sample_difference_rows=len(diagnostics),
        structure_or_clock_difference_rows=len(issues),minimum_math_tolerance={'abs':1e-12,'rel':1e-10},
        sample_finite_exact_bits=exact_sample_bits,maximum_sample_abs_error=max_abs,
        sample_expected_states=dict(expected_states),sample_actual_states=dict(actual_sample_states),
        microbatches=evidence_parts,actual_A76_native_pid=15827,actual_A76_native_exit=0)
    save_json('differences.json',dict(full_structure_or_clock=issues,independent_sample=diagnostics))
    return report


def main():
    print('B69 native PID',os.getpid(),flush=True)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    r=Reader()
    result={}
    start=time.monotonic()
    try:
        p,scope,root,w=preflight(r)
        _,b66,spec,core,c,geo=bootstrap(r)
        contracts,inp,rows,nodes,sample=load_expectations(r,spec,core)
        clock_models=reference_models(r,inp)
        print('B69 metadata / frozen expectations / reference cutoffs ready',flush=True)
        result=audit_parts(r,w,scope,root,p,b66,spec,core,c,geo,contracts,rows,nodes,sample,clock_models)
    except BaseException:
        result.update(status='FAILED_VALIDATION_PROCESS',error=traceback.format_exc())
        print(result['error'],flush=True)
        raise
    finally:
        result.update(pid=os.getpid(),peak_rss_bytes=rss(),elapsed_seconds=time.monotonic()-start,
                      read_bytes=dict(r.bytes),open_ledger=r.ledger,production_source_reopened=0,
                      H2_parts_opened=0,A70_answer_opens=0,raw_formula_recalculation=0,efficacy=0,
                      metadata_accounting='Reader records named pinned opens. B68 static control loader separately verifies its small manifests and control buffers.')
        save_json('result.json',result)
    print(json.dumps({k:v for k,v in result.items() if k in ('status','all_keys','sample_keys','sample_difference_rows',
          'structure_or_clock_difference_rows','peak_rss_bytes','read_bytes')},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
