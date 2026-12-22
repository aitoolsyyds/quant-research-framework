"""PRICE265 native-shape supply bridge over the accepted A62 route registry and kernels."""
from dataclasses import dataclass
from datetime import date,datetime
from hashlib import sha256
from pathlib import Path
from types import ModuleType,MethodType,SimpleNamespace
import ast
import json
import math
import re
import sys

import pyarrow as pa

H=Path(__file__).resolve().parent
N=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
B54_PLAN=N/'B_PRICE265原生供给与open读集_v54'/'open_projection_plan.json'
A62=Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave9/std5_native_release_candidate_v2/models/a62')
A62_SHA='f969503c3e6704d65c2567a5f1c395e7c8042ddfdc323d1394801bca63320ad0'
B52=N/'B_正式供给采用与参考准备_v52'
B52_SHA='ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc'
VERSION='B56_PRICE265_REAL_JOIN_REPAIR_V1'
REAL='REAL'
FIXTURE='ARTIFICIAL_NATIVE_SHAPE'
MODEL='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
MAX_DAYS=7400
OPEN_SCHEMA={'permaticker':pa.int64(),'date':pa.date32(),'source_row_id':pa.int64(),'open':pa.float64()}


def check(ok,why):
    if not ok:raise ValueError(why)
def hash_bytes(b):return sha256(b).hexdigest()

def read_pin(path,pin):
    b=path.read_bytes()
    check((len(b),hash_bytes(b))==(pin['bytes'],pin['sha256']),'PIN:'+str(path))
    return b

def mf(folder,digest):
    raw=(folder/'delivery_manifest.json').read_bytes()
    check(hash_bytes(raw)==digest,'MANIFEST:'+str(folder))
    return {r['relative_path']:r for r in json.loads(raw)['files']}

def replace(text,old,new,count):
    check(text.count(old)==count,'EXACT_PINNED_BOUNDARY_PATCH:'+old)
    return text.replace(old,new)

def from_code(path,text,name):
    mod=ModuleType(name);mod.__file__=str(path);sys.modules[name]=mod
    exec(compile(text,str(path),'exec'),vars(mod))
    return mod


@dataclass(frozen=True)
class NativeQuickSlice:
    rows:tuple
    calendar:tuple
    closes:tuple
    availability:tuple
    security_ids:tuple
    snapshot:str
    model_id:str
    price_unit:str
    volume_unit:str
    origin:str
    pool_manifest:object=None


class NativeAPI:
    def __init__(self,origin,*,on_public_pins=None):
        check(origin in {REAL,FIXTURE},'EXPLICIT_PRICE_NATIVE_ORIGIN')
        self.origin=origin
        self.locator_prefix='B54_REAL:' if origin==REAL else 'B54_FIXTURE:'
        self.origin_prefix='B54_REAL_' if origin==REAL else 'B54_FIXTURE_'
        base=A62/'scoped.py'
        raw=read_pin(base,mf(A62,A62_SHA)['scoped.py']).decode()
        raw=replace(raw,'origin="ARTIFICIAL", prepared_hash','origin=prepared.context.x["origin"], prepared_hash',1)
        raw=replace(raw,'origin="ARTIFICIAL",\n                    security_id=ctx.p','origin=ctx.x["origin"],\n                    security_id=ctx.p',1)
        raw=replace(raw,'snapshot=ctx.x["snapshot"], calendar_id=ctx.x["calendar_id"]))',
                    'snapshot=ctx.x["snapshot"], calendar_id=ctx.x["calendar_id"], origin=ctx.x["origin"], input_hash=self.input_hash))',1)
        self.mod=from_code(base,raw,'_b54_a62')
        if on_public_pins is not None:
            base_add=self.mod.PublicInputs.add
            def add(inputs,pins):
                base_add(inputs,pins)
                on_public_pins(inputs.pins)
            self.mod.PublicInputs.add=add
        self.engine=self.mod.API()
        self.units=self.engine.finite.UNITS.copy()
        self._native_context()
        self._native_quick()
        self._emissions()
        check(len(self.engine.sources)==265 and sum(len(x['components']) for x in self.engine.catalog.values())==316,'A62_SCOPE_ROUTE_COMPONENT_UNION')

    def _native_context(self):
        c=self.engine.finite
        path=Path(c.__file__)
        raw=self.engine.public.read(path).decode()
        raw=replace(raw,"x['origin']!='ARTIFICIAL'","x['origin']!=B54_ORIGIN",1)
        raw=replace(raw,".startswith('ARTIFICIAL_')",".startswith(B54_PROVENANCE)",2)
        raw=replace(raw,"r'ARTIFICIAL:[A-Za-z0-9_]+'","r'SHARADAR:[1-9][0-9]*'",1)
        raw=replace(raw,">4096:",">B54_MAX_DAYS:",1)
        raw=replace(raw,".startswith('ARTIFICIAL:')",".startswith(B54_LOCATOR)",1)
        # The legacy finite kernels receive the same native identity & clock context.
        # The field-by-field A62 getter has already checked dependency assumed clocks.
        raw=replace(raw,"dict(native_security_id=self.p,session_date=", "dict(origin=self.x['origin'],native_security_id=self.p,session_date=",1)
        vars(c).update(B54_ORIGIN=self.origin,B54_PROVENANCE=self.origin_prefix,B54_LOCATOR=self.locator_prefix,B54_MAX_DAYS=MAX_DAYS)
        node,=[n for n in ast.parse(raw).body if isinstance(n,ast.ClassDef) and n.name=='Context']
        exec(compile(ast.Module([node],type_ignores=[]),str(path),'exec'),vars(c))

    def _native_quick(self):
        # C44 is the accepted native quick-slice path through the same bound
        # C_Qlib/Formulaic function. Lift the one exact method and bind origin
        # before creating rows; no ArtificialPacket constructor can see them.
        p=self.mod.C44/'bridge.py'
        text=self.engine.public.read(p).decode()
        node,=[x for cl in ast.parse(text).body if isinstance(cl,ast.ClassDef) and cl.name=='Runtime'
               for x in cl.body if isinstance(x,ast.FunctionDef) and x.name=='quick']
        method=ast.unparse(node)
        method=replace(method,"origin='REAL'","origin=ctx.x['origin']",1)
        method=replace(method,'p = RealSlice(', 'p = NativeQuickSlice(',1)
        method=replace(method,"obj.policy['volume_unit'])","obj.policy['volume_unit'], ctx.x['origin'])",1)
        method=replace(method,"z['origin'] != 'REAL'","z['origin'] != ctx.x['origin']",1)
        ns=dict(json=json,SimpleNamespace=SimpleNamespace,date=date,NativeQuickSlice=NativeQuickSlice)
        exec(compile(method,str(p)+':quick_native_scope','exec'),ns)
        helper=SimpleNamespace(f=self.engine.finite,emit=lambda *args,**kw:self.engine.finite.emit(*args,**kw))
        self.engine.finite.quick=MethodType(ns['quick'],helper)

    def _emissions(self):
        # The shared numerical functions use their module emit helpers to
        # construct metadata. Bind the native origin at these boundaries.
        for mod in (self.engine.finite,self.engine.candle):
            old=mod.emit
            def emit(route,ctx,*args,_old=old,**kw):
                row=_old(route,ctx,*args,**kw)
                row['origin']=ctx.x['origin']
                return row
            mod.emit=emit
        old=self.engine.recursive.emit
        def rec_emit(rec,ctx,*args,**kw):
            row=old(rec,ctx,*args,**kw);row['origin']=ctx.x['origin'];return row
        self.engine.recursive.emit=rec_emit

    def prepare(self,pid,calendar,observed,opens,*,provenance):
        """Single native dense grid. Observed rows originate from B52 leaf-normalized B51."""
        check(type(pid)is int and pid>0 and 0<len(calendar)<=MAX_DAYS,'PRICE_NATIVE_OR_SESSION_BOUND')
        check(type(provenance)is dict and set(provenance)=={'origin','snapshot','calendar_id','open_projection_sha','base_supply_sha'} and provenance['origin']==self.origin,'EXACT_NATIVE_SUPPLY_PROVENANCE')
        check(provenance['snapshot'].startswith(self.origin_prefix) and provenance['calendar_id'].startswith(self.origin_prefix),'EXPLICIT_NATIVE_SCOPE_SNAPSHOT')
        check(all(re.fullmatch('[0-9a-f]{64}',provenance[k]) is not None for k in ('open_projection_sha','base_supply_sha')),'EXACT_NATIVE_INPUT_SHA_TYPES')
        sid='SHARADAR:'+str(pid)
        days={c['date'] for c in calendar}
        check(all(str(k) in days for k in observed),'NATIVE_OBSERVATION_NOT_IN_CALENDAR')
        expected_keys=set()
        rows=[]
        for i,c in enumerate(calendar):
            d=date.fromisoformat(c['date']);r=observed.get(d)
            fields={}
            op=None
            if r is not None:
                check(r['security_id']==sid and r['date']==d.isoformat() and r['origin']==self.origin
                      and r['present'] is True and r['actual_published_at'] is None and r['actual_available_at'] is None,
                      'EXACT_NATIVE_ROW_AND_ACTUAL_NULL')
                pieces=r['locator'].split(':')
                check(len(pieces)>=4 and pieces[-1].isdigit() and pieces[-2].isdigit() and pieces[-3].isdigit(),'PHYSICAL_ORIGINAL_RG_OFFSET_ORDINAL')
                expected_prefix='A61_REAL:P:' if self.origin==REAL else 'SYNTHETIC_A61:P:'
                check(r['locator'].startswith(expected_prefix),'EXACT_B52_SOURCE_LOCATOR_NAMESPACE')
                ord0=int(pieces[-1])
                rowkey=(pid,d,ord0)
                expected_keys.add(rowkey)
                op=opens.get(rowkey)
                at=r['assumed_available_at']
                if at is not None:
                    check(self.engine.finite.CLOCK(at)>=self.engine.finite.CLOCK(c['ready_at']),'NATIVE_ASSUMED_CLOCK_PRECEDES_SESSION_MODEL')
            for field,unit in self.units.items():
                if r is None:
                    val=None;state='SOURCE_NULL';clock=c['ready_at']
                    loc=f'{self.locator_prefix}ABSENT:{pid}:{d}:{field}'
                else:
                    mask=r['field_issue_mask']
                    check(type(mask)is int and mask>=0,'EXACT_SOURCE_FIELD_QUALITY_MASK')
                    clock=r['assumed_available_at']
                    loc=self.locator_prefix+'P:'+':'.join(pieces[-3:])+':'+field
                    if field=='open':
                        if rowkey not in opens:
                            val=None;state='UNKNOWN'
                            loc=self.locator_prefix+'OPEN_CACHE_GAP:'+':'.join(pieces[-3:])
                        elif op is None:
                            val=None;state='SOURCE_NULL'
                        elif mask&897 or not math.isfinite(op) or op<=0:
                            val=None;state='KNOWN_INVALID'
                        else:
                            val=op;state='VALID'
                    else:
                        val=r['values'][field]
                        q=r['quality'][field]
                        check(type(q)is bool,'EXACT_B51_ROLE_QUALITY')
                        if field in r['observed_null']:
                            val=None;state='SOURCE_NULL'
                        elif not q or val is None or not math.isfinite(val) or (val<0 if field=='volume' else val<=0):
                            val=None;state='KNOWN_INVALID'
                        else:state='VALID'
                fields[field]=dict(value=val,state=state,source_field='stocks.'+field,unit=unit,
                                   available_at=clock,locator=loc)
            rows.append(dict(security_id=sid,index=i,observed=r is not None,fields=fields))
        check(set(opens)<=expected_keys,'OPEN_FROM_DIFFERENT_NATIVE_DATE_OR_ORDINAL')
        # Bind the accepted source parents even when their normalized cells agree.
        snapshot=provenance['snapshot']+'_'+self.mod.digest(provenance)
        packet=dict(origin=self.origin,snapshot=snapshot,calendar_id=provenance['calendar_id'],
                    ids=[sid],calendar=calendar,rows=rows,schedules=[])
        return self.engine.prepare(packet)

    def calculate(self,p,q,sources=None):
        scope=self.engine.bind(p,q,sources)
        check(scope['origin']==self.origin,'PRICE_SCOPE_ORIGIN')
        if self.origin==REAL:
            sid,=p.context.ids
            assert_real_schedule(scheduled_natives(self),sid,q)
            check(scope['sources']==list(self.engine.sources),'REAL_PRICE_PILOT_FULL_SOURCE_SET')
        rows=self.engine.calculate(p,scope)
        for r in rows:
            check(r['origin']==self.origin,'PRICE_ORIGIN_EMISSION')
            r.update(native_security_id=int(r['security_id'].split(':')[1]),actual_published_at=None,
                     actual_available_at=None,availability_model_id=MODEL,execution_version=VERSION)
        return rows


def open_index(table,permitted_natives):
    check(isinstance(table,pa.Table) and set(table.column_names)==set(OPEN_SCHEMA) and len(table.column_names)==4
          and all(table.schema.field(k).type==v for k,v in OPEN_SCHEMA.items()),'EXACT_NARROW_OPEN_SCHEMA')
    lookup={};ordinals=set();id_dates=set()
    for batch in table.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            pid,d,o=[r[k] for k in ('permaticker','date','source_row_id')]
            check(type(pid)is int and pid in permitted_natives and type(d)is date and type(o)is int and o>=0,
                  'OPEN_SOURCE_NATIVE_DATE_ORDINAL')
            rd=(pid,d)
            check(o not in ordinals and rd not in id_dates,'OPEN_DUPLICATE_NATIVE_DATE_OR_ORDINAL')
            ordinals.add(o);id_dates.add(rd);lookup[pid,d,o]=r['open']
    return lookup


def open_content_sha(table):
    """Canonical open-table hash over Arrow IPC, independent of input chunking."""
    schema=pa.schema(list(OPEN_SCHEMA.items()))
    canonical=pa.Table.from_arrays([table[k].combine_chunks() for k in OPEN_SCHEMA],schema=schema)
    sink=pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,schema) as writer:
        writer.write_table(canonical)
    return sha256(memoryview(sink.getvalue())).hexdigest()


def plan_scope(api):
    plan=json.loads(B54_PLAN.read_bytes())
    rows=[]
    for q in plan['scope']:
        for sec in q['output_ids']:
            for sid in api.engine.sources:
                for c in api.engine.catalog[sid]['components']:
                    rows.append([sid,q['period_id'],sec,c])
    check(len(rows)==len(set(map(tuple,rows)))==5056,'PRICE265_EXACT_EXPECTED5056_KEYS')
    return dict(schedules=plan['scope'],keys=rows,components=316,source_count=265,
                unique_native_count=14,policy='2018 registered seeds and STC1997 retained; no ALXN seasonal target')


def accepted_real_parts(api,prepared_supply,open_table,open_receipt,*,current_projection_run_id):
    """Pure join proposal for the later pilot after B54 open projection is adopted."""
    check(api.origin==REAL,'REAL_SUPPLY_ORIGIN_REQUIRED')
    b52m=mf(B52,B52_SHA)
    expected=json.loads(read_pin(B52/'prepared_binding.json',b52m['prepared_binding.json']))
    check(prepared_supply.describe()==expected['manifest'] and prepared_supply.fingerprint()==expected['prepared_fingerprint'],'EXACT_B52_NORMALIZED_OBSERVATIONS')
    plan_raw=B54_PLAN.read_bytes()
    plan=json.loads(plan_raw)
    expect_plan=hash_bytes(plan_raw)
    check(type(open_receipt)is dict and open_receipt.get('state')=='EXHAUSTED_SUCCESS'
          and open_receipt.get('open_plan_sha256')==expect_plan and open_receipt.get('origin')==REAL
          and type(current_projection_run_id)is str and re.fullmatch('[0-9a-f]{32}',current_projection_run_id)
          and open_receipt.get('projection_run_id')==current_projection_run_id
          and open_receipt.get('b51_projection_run_id')=='6b9fcf3a7a1c49dd83be12172ccff099'
          and open_receipt.get('projection_rows')==open_table.num_rows,'OPEN_RECEIPT_EXACT_FRESH_SCOPE')
    source_ids=set(plan['native_ids'])
    check(open_table.num_rows<=40187 and open_table.nbytes<=8*2**20,'EXACT_PLANNED_OPEN_SIZE_BOUND')
    lookup=open_index(open_table,source_ids)
    check(open_receipt.get('open_content_sha256')==open_content_sha(open_table),'EXACT_OPEN_TYPED_CONTENT_DIGEST')
    bounds={int(pid):tuple(map(date.fromisoformat,rng)) for pid,rng in plan['source_input_ranges'].items()}
    sessions,_,groups=prepared_supply._parts
    expected_keys=set()
    scoped={}
    for pid,(lo,hi) in bounds.items():
        data={d:r for d,r in groups.get(pid,{}).items() if lo<=d<=hi}
        expected_keys.update((pid,d,int(r['locator'].rsplit(':',1)[1])) for d,r in data.items())
        scoped[pid]=data
    check(set(lookup)==expected_keys,'OPEN_EXACT_B51_OBSERVED_KEY_MATCH')
    calendar=[dict(date=s['date'],close_at=s['close_at'],ready_at=s['input_ready_at']) for s in sessions]
    provenance=dict(origin=REAL,snapshot='B54_REAL_B51_SNAPSHOT_WITH_OPEN',calendar_id='B54_REAL_ACCEPTED_XNAS',
                    base_supply_sha=expected['prepared_fingerprint'],open_projection_sha=open_receipt['open_content_sha256'])
    return calendar,scoped,lookup,provenance


def scheduled_natives(api):
    """Use only B54 pilot endpoints and their assigned securities."""
    by_native={}
    for row in plan_scope(api)['schedules']:
        for sid in row['output_ids']:
            pid=int(sid.split(':')[1])
            q={k: row[k] for k in ('period_id','observation_endpoint','signal_at')}
            by_native.setdefault(pid,[]).append(dict(q,output_ids=[sid]))
    return by_native


def assert_real_schedule(by_native,sid,queries):
    pid=int(sid.split(':')[1])
    actual=sorted(queries,key=lambda q:q['period_id'])
    expected=sorted(by_native.get(pid,()),key=lambda q:q['period_id'])
    check(bool(expected) and actual==expected,'REAL_PRICE_PILOT_EXACT_TARGET_DATES_IDS_AND_CLOCKS')


def prepare_real_natives(api,prepared_supply,open_table,open_receipt,*,current_projection_run_id):
    """Yield one approved native and its complete paired schedule at a time."""
    calendar,observed,opens,provenance=accepted_real_parts(
        api,prepared_supply,open_table,open_receipt,current_projection_run_id=current_projection_run_id)
    by_native=scheduled_natives(api)
    opens_by_native={pid:{} for pid in by_native}
    for key,value in opens.items():
        opens_by_native[key[0]][key]=value
    for pid,schedules in by_native.items():
        supplied=api.prepare(pid,calendar,observed[pid],opens_by_native[pid],provenance=provenance)
        for q in schedules:
            session=calendar[supplied.index[q['observation_endpoint']]]
            check(api.engine.finite.CLOCK(session['ready_at'])==api.engine.finite.CLOCK(q['signal_at']),
                  'REAL_PILOT_EXACT_FIRST_NEXT_SESSION_MODEL_CLOCK')
        yield pid,supplied,schedules
