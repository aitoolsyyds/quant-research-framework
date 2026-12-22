"""A69 CALIBRATION61 scope and adaptation of the adopted B52/B49 pure kernels."""
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
import json
import math
from pathlib import Path
from types import ModuleType

HOME = Path(__file__).resolve().parent
N = HOME.parent
B52 = N/'B_正式供给采用与参考准备_v52'
A68 = N/'A_MONTH61校准输入物化_v68'
CTL = N.parents[1]/'中控/新中控接手_2026-12-01'
B53 = N/'B_首批61跨日期真实公式试点_v53'
PINS = {
    B52/'delivery_manifest.json': 'ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc',
    B53/'delivery_manifest.json': '516c1a5077a92daf54de7748e4e3f990ff1b8e3488bd17bcaa26ed1e068c52bd',
    A68/'delivery_manifest.json': '7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55',
    CTL/'A68校准输入交付成员中控核验_v1.json': '89d115e9d78b6bdbb503ec415390af61030c93a57e96ea90e3a75122d8da9796',
}
ART = 'ARTIFICIAL_NATIVE_SHAPE'
REAL = 'REAL'
SCOPE = 'A69_MONTH61_DENSE08_AND_B5_OVERLAY_CALIBRATION_CLOSE_PLUS_ONE_V1'
CLOCK = 'MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL'
CUTOFF = '201912'
MAX_OBS = 300_000
MAX_DAYS = 7400
MIB = 2**20
FIELDS = ('high','low','close','closeadj','closeunadj','volume')
MASKS = dict(zip(FIELDS,(898,900,776,800,832,784),strict=True))
REAL_NAMESPACES = {641563,641950}


def check(ok, message):
    if not ok:
        raise ValueError(message)


def sha(b):
    return sha256(b).hexdigest()


def wire(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def standard_key(row):
    return row['period_id'],row['native_security_id'],row['source_id'],row['component_id']


def members(obj):
    return {x['relative_path']:x for x in obj['files']}


def module(name,path,raw,imports=()):
    import sys
    m=ModuleType(name)
    m.__file__=str(path)
    m.__dict__.update(imports)
    sys.modules[name]=m
    exec(compile(raw,str(path),'exec'),vars(m))
    return m


class Engine:
    def __init__(self,io,origin,scoped_patch):
        self.origin=origin
        io.register(PINS)
        self.m52=members(io.json(B52/'delivery_manifest.json'))
        self.b53=members(io.json(B53/'delivery_manifest.json'))
        def read52(name):
            path=B52/name
            io.register({path:self.m52[name]})
            return io.read(path)
        raw_binding=read52('bindings.json')
        pins=json.loads(raw_binding)
        direct=['b49_manifest','b49_scoped.py','b49_component_reuse.py','b49_public_pins.json',
                'descriptor','reference_parser','reference_guard']
        io.register({Path(pins[k]['path']):pins[k] for k in direct})
        buffers={k:io.read(Path(pins[k]['path'])) for k in direct}
        mb49=members(json.loads(buffers['b49_manifest']))
        for target,key in [('scoped.py','b49_scoped.py'),('component_reuse.py','b49_component_reuse.py'),
                           ('public_pins.json','b49_public_pins.json')]:
            check(mb49[target]['sha256']==pins[key]['sha256'],'B49_COMPONENT_PIN')
        patch_path=Path(scoped_patch['path'])
        check(patch_path==HOME/'scoped_a89.py','EXACT_A89_SCOPED_SOURCE_PATH')
        buffers['b49_scoped.py']=io.read(patch_path,scoped_patch)
        pins['b49_scoped.py']=scoped_patch
        io.register({Path(v['path']):v for v in json.loads(buffers['b49_public_pins.json']).values()})
        self.kernel=module('kernel_binding',B52/'kernel_binding.py',read52('kernel_binding.py'))
        # Reuse B52's reference parsers and DTO format without constructing its B50 Pilot.
        self.b52=module('_a69_b52_supply',B52/'supply.py',read52('supply.py'))
        self.mod,self.api=self.kernel.bootstrap(pins,buffers,origin,MAX_DAYS)
        self.units=self.mod.FIELDS
        self.prefix='A61_REAL:' if origin==REAL else 'SYNTHETIC_A61:'
        self.provenance='A61_REAL_' if origin==REAL else 'SYNTHETIC_A61_'
        self.descriptor=json.loads(buffers['descriptor'])
        check({f:self.api.code.month_plan['masks'][f] for f in FIELDS}==MASKS and len(self.api.month_ids)==56
              and len(self.api.reference_ids)==5,'PINNED_SOURCE_PARTITION_AND_MASKS')
        self.catalog=self.api.catalog
        self.public_pin=pins
        self.ref_buffers=buffers
        self.bindings=dict(b52=PINS[B52/'delivery_manifest.json'],b53=PINS[B53/'delivery_manifest.json'],
            b49=pins['b49_manifest']['sha256'],b52_supply=self.m52['supply.py']['sha256'],
            b52_dispatch=self.m52['kernel_binding.py']['sha256'],catalog=self.mod.hash_object(self.catalog),
            b49_scoped_no_history_unit_patch=scoped_patch['sha256'])

    def references(self,buffers,pins):
        parser=object.__new__(self.b52.Pilot)
        parser.origin=self.origin
        parser.pins,parser.buffers=self.public_pin,self.ref_buffers
        parser.engine,parser.mod=self.api,self.mod
        parser.prefix,parser.provenance=self.prefix,self.provenance
        parser.reference_pins=pins
        parser.start,parser.end=date(1997,12,31),date(2025,12,31)
        return parser.reference(buffers)

    def prepared(self,native,table,sessions,refs,namespace):
        check(len(table)<=MAX_DAYS and 0<len(sessions)<=MAX_DAYS,'A69_PER_NATIVE_CONTEXT_LIMIT')
        sid=f'SHARADAR:{native}'
        days={c['date']:c for c in sessions}
        rows={}
        ordinals=set()
        specials=REAL_NAMESPACES if self.origin==REAL else set(namespace['overlay_ids'])
        expected_namespace=2 if native in specials else 1
        original=self.descriptor['source_row_group_prefix'] if self.origin==REAL else namespace['original_prefix']
        original_count=self.descriptor['source']['source_rows'] if self.origin==REAL else namespace['original_rows']
        for batch in table.to_batches(max_chunksize=2048):
            for r in batch.to_pylist():
                d=r['date'].isoformat()
                check(r['native_security_id']==native and d in days and d not in rows,'A69_NATIVE_AXIS')
                check(r['published_at'] is r['available_at'] is None,'ACTUAL_PUBLISH_AND_READY_UNKNOWN')
                oid,gr,off=(r['source_row_id'],r['original_row_group'],r['original_row_offset'])
                ns,cgr,coff,co=(r['source_namespace_id'],r['carrier_row_group'],r['carrier_row_offset'],r['carrier_physical_ordinal'])
                identity=namespace['carriers'][f'{ns}:{cgr}']
                check(ns==expected_namespace and r['ordinary_observation_ready'] is (True if ns==2 else None)
                      and 0<=coff<identity['rows'] and co==identity['start']+coff,'A69_CARRIER_NAMESPACE_AND_RANGE')
                check(0<=gr<len(original) and 0<=off and oid==original[gr]+off and oid not in ordinals
                      and oid<(original[gr+1] if gr+1<len(original) else original_count),'A69_ORIGINAL_PHYSICAL_LOCATOR')
                if ns==2:
                    check(r['ticker']==namespace['overlay_tickers'][str(native)]
                          and d>=namespace['separation'][str(native)],'A69_EXACT_POST_SEPARATION_ONLY')
                ordinals.add(oid)
                at=r['assumed_available_at']
                if at is not None:
                    check(not (getattr(at,'nanosecond',0) or at.microsecond)
                          and at>=self.b52.clock(days[d]['input_ready_at']),'A69_ASSUMED_PRICE_CLOCK')
                mask=r['field_issue_mask']
                check(type(mask)is int and 0<=mask<=65535,'A69_SOURCE_QUALITY_MASK')
                values,quality,observed_null={},{},[]
                for f in FIELDS:
                    v=r[f]
                    expected=(mask&MASKS[f])==0
                    finite=v is not None and math.isfinite(v)
                    domain=None if v is None else finite and (v>=0 if f=='volume' else v>0)
                    check(r[f+'_purpose_quality_ready'] is expected and r[f+'_domain_ready'] is domain,
                          'A69_PURPOSE_FLAG_OR_DOMAIN:'+f)
                    values[f]=v if finite else None
                    quality[f]=expected and (v is None or finite)
                    if v is None:
                        observed_null.append(f)
                rows[d]=dict(origin=self.origin,security_id=sid,date=d,present=True,values=values,quality=quality,
                     observed_null=observed_null,field_issue_mask=mask,
                     assumed_available_at=None if at is None else at.isoformat(),
                     actual_published_at=None,actual_available_at=None,
                     locator=f'{self.prefix}P:{ns}:{cgr}:{coff}:{co}:{gr}:{off}:{oid}')
        leaves={}
        grid=[]
        for c in sessions:
            d=c['date']
            if d not in rows:
                rows[d]=dict(origin=self.origin,security_id=sid,date=d,present=False,values=dict.fromkeys(FIELDS),
                     quality=dict.fromkeys(FIELDS,False),observed_null=[],field_issue_mask=0,assumed_available_at=None,
                     actual_published_at=None,actual_available_at=None,locator=f'{self.prefix}ABSENT:{native}:{d}')
            r=rows[d]
            check(r['locator'] not in leaves,'A69_DUPLICATE_CARRIER_LOCATOR')
            leaves[r['locator']]=d
            grid.append(r)
        return self.api.prepare(dict(origin=self.origin,snapshot=self.provenance+'STOCKS',
            calendar_id=self.provenance+'XNAS',ids=[sid],sessions=sessions,rows=grid,units=self.units,reference=refs)),leaves

    def calculate(self,native,table,sessions,refs,namespace,targets,identity):
        ctx,price_dates=self.prepared(native,table,sessions,refs,namespace)
        sid=f'SHARADAR:{native}'
        public={row['locator'] for part in ('ff3','rf') for row in refs[part]['rows']}
        schedules=[dict(period_id=t['period_id'],observation_endpoint=t['observation_end'],
                        score_at=t['score_at'],output_ids=[sid]) for t in targets]
        for t in targets:
            calendar_ready=self.b52.clock(ctx.by_day[t['observation_end']]['input_ready_at'])
            score=self.b52.clock(t['score_at'])
            check(score==self.b52.clock(t['qualification_model_clock'])==calendar_ready+timedelta(seconds=1),
                  'A69_QUALIFICATION_AND_SCORE_CLOCK_MUST_BE_NEXT_CLOSE_PLUS_ONE')
        scope=self.api.bind(ctx,schedules)
        month_refs={r['locator']:[d['locator'] for d in r['dependencies']]
                    for r in ctx.month_index.rows.values()}
        wanted={(t['period_id'],native,s,'raw') for t in targets for s in self.catalog}
        by_period={t['period_id']:t for t in targets}
        all_rows=self.api.calculate(ctx,scope)
        for row in all_rows:
            row.update(native_security_id=native,factor_input_origin=self.origin,
                       typed_supply_manifest_hash=identity,scope_profile=SCOPE,
                       qualification_model_clock=by_period[row['period_id']]['qualification_model_clock'],
                       qualification_model_id=CLOCK,assumed_model_id=self.b52.MODE,
                       source_file_id=self.descriptor['source']['source_file_id'] if self.origin==REAL else 'ARTIFICIAL_A69_FILE',
                       source_snapshot_id=self.descriptor['source']['source_snapshot_id'] if self.origin==REAL else 'ARTIFICIAL_A69_SNAPSHOT',
                       physical_locator_convention='P:namespace:carrier_rg:carrier_offset:carrier_ordinal:orig_rg:orig_offset:orig_ordinal')
            key=standard_key(row)
            check(key in wanted,'A69_UNEXPECTED_OR_DUPLICATE_RAW_KEY')
            wanted.remove(key)
            source=self.catalog[row['source_id']]
            check(row['raw_kind']=='float64' and row['unit_basis']==source['unit']
                  and row['source_version']==source['source_version'] and row['project_version']==source['project_version']
                  and row['parameters']==source['parameters'] and row['origin']==self.origin,'A69_EXACT_SOURCE_CONTRACT')
            if row['state']=='FINITE':
                check(type(row['raw_value']) is float and math.isfinite(row['raw_value']),'A69_FINITE_ORIGIN')
            else:
                check(row['state'] in ('SOURCE_NULL','HELD') and row['raw_value'] is None,'A69_MISSING_KEY_MUST_BE_EXPLICIT')
            check(row['score'] is row['actual_published_at'] is row['actual_available_at'] is None,'A69_RAW_ONLY')
            deps=row['dependency_locators']
            values=deps if isinstance(deps,list) else list(deps.values())
            direct=[x for x in values if x not in month_refs]
            derived={x:month_refs[x] for x in values if x in month_refs}
            row['physical_month_dependencies']=derived
            for leaf in direct+[x for more in derived.values() for x in more]:
                if leaf in public:
                    continue
                check(type(leaf)is str and ':' in leaf,'A69_UNTYPED_LEAF')
                base,field=leaf.rsplit(':',1)
                check(base in price_dates and field in FIELDS and price_dates[base]<=row['observation_endpoint'],
                      'A69_UNRESOLVED_OR_FUTURE_PHYSICAL_LEAF:'+leaf)
            yield row
        check(not wanted,'A69_MISSING_KEYS')
