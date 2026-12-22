"""Year partitions over a shared, versioned native input prefix."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from types import ModuleType

HERE=Path(__file__).resolve().parent
PROJECT=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股')
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
BASE=NUM/'C_技术265六日固定参考边界修复_v127/calibrate.py'
PLAN=Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave9/std5_native_release_candidate_v2/models/C125_READSET.json')
BASE_SHA='ad234e5988fe571457ec0901fa2382da722c532ea7d35933bd2ff518e3fddee0'
PLAN_SHA='fc6ac449a883202422b837b03d3ec2b21066654f61e0b672c1ad187417990b2d'
KEY=('period_id','security_id','source_id','component_id')


def require(test, reason):
    if not test:
        raise ValueError(reason)


def pinned(path,digest):
    raw=path.read_bytes()
    require(sha256(raw).hexdigest()==digest,'VERSION_PIN '+path.name)
    return raw


def runtime(*, artificial):
    core=ModuleType('_price265_fixed_reference')
    core.__file__=str(BASE)
    exec(compile(pinned(BASE,BASE_SHA),str(BASE),'exec'),vars(core))
    plan=json.loads(pinned(PLAN,PLAN_SHA))
    engine=core.frozen_module(plan['upstream_code']['b56'],'_price265_production_b56')
    bridge=core.frozen_module(plan['upstream_code']['bridge'],'_price265_production_bridge')
    checkpoint=core.frozen_module(plan['upstream_code']['checkpoint'],'_price265_production_checkpoint')
    api=engine.NativeAPI(engine.FIXTURE if artificial else engine.REAL)
    ids=tuple(x['source_id'] for x in plan['sources'])
    require(len(ids)==265 and set(ids)==set(api.engine.sources),'EXACT_FIXED_REGISTRY')
    require(sum(len(x['components']) for x in plan['sources'])==316,'EXACT_316_COMPONENTS')
    return core,plan,api,bridge,checkpoint,ids


def select_dates(native, appointments, rosters):
    """C136 decision-day rows select emission only; all observations can warm kernels."""
    ordered=[x['observation_session'] for x in appointments]
    require(ordered and ordered==sorted(set(ordered)),'ORDERED_OUTPUT_SCHEDULE')
    eligible=[]
    for row in appointments:
        day=row['decision_session']
        instant=datetime.fromisoformat(row['qualification_asof_at'])
        score=datetime.fromisoformat(row['score_at'])
        require(day>row['observation_session'] and score==instant+timedelta(seconds=1)
                and row['quote_ready_at']==row['qualification_asof_at']
                and row['actual_published_at'] is row['actual_available_at'] is None,'C136_CLOCK_BOUNDARY')
        r=rosters[day]
        require(native in r and r[native] in (0,1,2),'COMPLETE_NATIVE_ROSTER_STATE')
        if r[native]==1:
            eligible.append(row['observation_session'])
    return eligible


def mask_from_carrier(native, arrays, index, appointments):
    """Select one native from the existing C136 NPZ/index already checked by the caller."""
    require(index['policy']=='C136_YEARLY_D66_COMPATIBLE_V1' and
            index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2} ,'C136_INDEX_SCHEMA')
    require(index['appointments']==appointments and index['actual_available_at'] is index['actual_published_at'] is None,
            'C136_INDEX_TIME_BINDING')
    natives=list(map(int,arrays['native']))
    dates=arrays['date'].tolist()
    require(natives.count(native)==1 and len(set(natives))==len(natives) and
            dates==[x['decision_session'] for x in appointments] and
            arrays['state'].shape==(len(dates),len(natives)),'C136_AXIS_SHAPE')
    pos=natives.index(native)
    mapped={d:{native:int(arrays['state'][i,pos])} for i,d in enumerate(dates)}
    return select_dates(native,appointments,mapped)


@dataclass
class NativePrefix:
    rt: tuple
    native: int
    calendar: list
    observed: dict
    opening: dict
    provenance: dict

    @classmethod
    def prepare(cls,rt,native,calendar,raw,provenance):
        core,_,api,bridge,_,_=rt
        days=[x['date'] for x in calendar]
        require(days==sorted(set(days)) and days[0]<=core.STC_SEED and core.SEED in days,
                'WHOLE_FIXED_SEED_CALENDAR')
        require(provenance['origin']==api.origin,'NATIVE_ORIGIN')
        seen,opening=bridge.cache_rows(raw,native,(days[0],days[-1]),api,origin=api.origin)
        return cls(rt,native,calendar,seen,opening,provenance)

    @classmethod
    def restore(cls,rt,native,calendar,folder,binding,provenance):
        """Use the existing C94 owned-window binding; invalid or stale state is rejected."""
        values,_=rt[4].load(folder,binding)
        require(set(values)=={native},'EXACT_WARMUP_NATIVE')
        return cls.prepare(rt,native,calendar,values[native],provenance)

    def rows(self,appointments,selected,sources=None):
        """Use the same fixed seed before and after each year boundary."""
        if not selected:
            return []
        core,plan,api,_,_,full=self.rt
        sources=list(full if sources is None else sources)
        require(selected==sorted(set(selected)) and len(set(sources))==len(sources) and
                set(sources)<=set(full),'EXACT_REGISTERED_REQUEST')
        tasks={r['observation_session']:r for r in appointments}
        stop=selected[-1]
        end=date.fromisoformat(stop)
        slots=[x for x in self.calendar if x['date']<=stop]
        quote={k:v for k,v in self.observed.items() if k<=end}
        opens={k:v for k,v in self.opening.items() if k[1]<=end}
        # Qlib rolling arithmetic can differ in the last bit if the prepended
        # calendar length changes. Bind Qlib to the same accepted endpoint path
        # in both the full-span and year-partitioned dispatch.
        qlib=[s for s in sources if s.startswith('QLIB::')]
        shared=[s for s in sources if s not in qlib]
        # At a single endpoint, both non-recursive subsets use the same 200-session input.
        if len(selected) == 1 and qlib and shared and not any(s in api.engine.seeds for s in sources):
            shared, qlib = shared + qlib, []
        rows=core.calculate(api,self.native,selected,slots,tasks,quote,opens,self.provenance,shared) if shared else []
        if qlib:
            for day in selected:
                rows.extend(core.calculate(api,self.native,[day],slots,tasks,quote,opens,self.provenance,qlib))
            rows.sort(key=lambda r:tuple(r[key] for key in KEY))
        core.validate_rows(rows,plan,{})
        need=sum(len(x['components']) for x in plan['sources'] if x['source_id'] in sources)*len(selected)
        require(len(rows)==need,'YEAR_EXPECTED_COMPONENT_GRID')
        return rows

    def emit_years(self,appointments,selected,sink):
        years={}
        for day in selected:
            years.setdefault(day[:4],[]).append(day)
        for year,days in years.items():
            sink(year,self.rows(appointments,days))
