"""Artificial native-history policy over frozen B56/A62 PRICE265 dispatch."""
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from importlib.util import module_from_spec, spec_from_file_location
from hashlib import sha256
import json
import sys

H = Path(__file__).resolve().parent
B56 = H.parent/'B_PRICE265真实拼接修复_v56'
B56_MANIFEST = '731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d'
PROFILE = 'PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'
STC_PROFILE = 'PRICE_STC_RATIONAL_UNITY_256_NATIVE_START_NO_RESET_V1_CANDIDATE'
STC = 'TALIB::STC'
MONTH = 'MONTH_END_DAILY_SAMPLING_QUALIFICATION_NEXT_CLOSE_PLUS_1S'
EVENT = 'ARTIFICIAL_EVENT_CLOCK_TEST_ONLY'
BOUND = 'ARTIFICIAL_VERIFIED_SNAPSHOT_BOUNDARY'
UNKNOWN = 'ARTIFICIAL_UNKNOWN_LEFT_PREFIX'


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def load_native():
    data = (B56/'delivery_manifest.json').read_bytes()
    require(sha256(data).hexdigest() == B56_MANIFEST, 'EXACT_B56_MANIFEST')
    ref = next(r for r in json.loads(data)['files'] if r['relative_path']=='price_native.py')
    path = B56/ref['relative_path']
    raw = path.read_bytes()
    require((len(raw),sha256(raw).hexdigest()) == (ref['bytes'],ref['sha256']), 'EXACT_B56_BRIDGE')
    spec = spec_from_file_location('_b64_b56_frozen',path)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    exec(compile(raw,str(path),'exec'),vars(module))
    return module


@dataclass(frozen=True)
class HistoryBoundary:
    native_id: int
    coverage_start: str
    first_observed_date: str | None
    status: str
    evidence_ref: str


@dataclass(frozen=True)
class CandidateSupply:
    prepared: object
    history: HistoryBoundary
    history_hash: str
    first_index: int | None
    supply_hash: str


class Candidate:
    def __init__(self, *, on_public_pins=None):
        self.base = load_native()
        self.native = self.base.NativeAPI(self.base.FIXTURE, on_public_pins=on_public_pins)
        self.engine = self.native.engine

    def prepare(self, pid, calendar, observed, opens, *, provenance, history):
        require(type(history) is HistoryBoundary and type(history.native_id) is int
                and history.native_id == pid and history.status in {BOUND,UNKNOWN}
                and isinstance(history.evidence_ref,str) and history.evidence_ref.startswith('ARTIFICIAL:'),
                'EXPLICIT_ARTIFICIAL_SAME_NATIVE_HISTORY_EVIDENCE')
        require(type(calendar) is list and len(calendar)>0
                and calendar[0]['date']==history.coverage_start, 'COMPLETE_DECLARED_SNAPSHOT_LEFT_EDGE')
        require(all(type(key) is date for key in observed),'EXACT_OBSERVED_DATE_KEYS')
        actual_first = min(observed).isoformat() if observed else None
        require(actual_first == history.first_observed_date,'OBSERVED_FIRST_SESSION_MUST_MATCH_EVIDENCE')
        frozen = self.native.prepare(pid,calendar,observed,opens,provenance=provenance)
        idx = frozen.index[actual_first] if actual_first is not None else None
        h = self.native.mod.digest(asdict(history))
        return CandidateSupply(frozen, history, h, idx, self.supply_identity(frozen,h,idx))

    def supply_identity(self, p, boundary_hash, first_index):
        return self.native.mod.digest(dict(
            prepared=p.prepared_hash,input=p.input_hash,history=boundary_hash,first_index=first_index))

    def bind(self, supplied, schedules, *, schedule_profile=MONTH, stc_profile=None, sources=None):
        require(type(supplied) is CandidateSupply, 'EXACT_CANDIDATE_SUPPLY')
        p = supplied.prepared
        require(p.api is self.engine and self.native.mod.digest(asdict(supplied.history))==supplied.history_hash,
                'CANDIDATE_HISTORY_BINDING')
        require(p.binding()==p.prepared_hash, 'CANDIDATE_PREPARED_BINDING')
        first = supplied.history.first_observed_date
        idx = p.index[first] if first is not None else None
        sid, = p.context.ids
        actual = min((i for (native,i), row in p.context.rows.items() if native==sid and row['observed']),default=None)
        require(sid==f'SHARADAR:{supplied.history.native_id}' and idx==actual
                and p.context.cal[0]['date']==supplied.history.coverage_start, 'CANDIDATE_REALIZED_BOUNDARY')
        require(supplied.first_index==idx and self.supply_identity(p,supplied.history_hash,idx)==supplied.supply_hash,
                'CANDIDATE_SUPPLY_IDENTITY')
        require(schedule_profile in {MONTH,EVENT}, 'ARTIFICIAL_SCORE_PROFILE')
        require(stc_profile is None or stc_profile == STC_PROFILE,'EXACT_STC_CANDIDATE_PROFILE')
        base = self.engine.bind(p,schedules,sources)
        for q in base['schedules']:
            row = p.context.cal[q['index']]
            ready = self.engine.finite.CLOCK(row['ready_at'])
            decision = self.engine.finite.CLOCK(q['signal_at'])
            if schedule_profile == MONTH:
                require(row['date'][:7] != ready.astimezone(ZoneInfo('America/New_York')).date().isoformat()[:7],
                        'MONTH_SAMPLE_REQUIRES_TERMINAL_SESSION')
                require(decision == ready + timedelta(seconds=1),'MONTH_QUALIFICATION_CLOCK_EXACT_PLUS_ONE_SECOND')
        binding = dict(candidate=PROFILE,schedule_profile=schedule_profile,stc_profile=stc_profile,
                       supply_identity=supplied.supply_hash,base=base)
        return binding

    def calculate(self, supplied, binding):
        # Keep the accepted evaluator as the default before, during fixed
        # calls, and after the scoped adapter. No copied numerical route.
        p = supplied.prepared
        scope = binding['base']
        with self.native.mod.LOCK:
            expected = self.bind(supplied,scope['schedules'],
                                 schedule_profile=binding['schedule_profile'],stc_profile=binding['stc_profile'],
                                 sources=scope['sources'])
            require(self.native.mod.digest(expected)==self.native.mod.digest(binding),
                    'CANDIDATE_SCHEDULE_OR_SOURCE_SCOPE_DRIFT')
            prior = self.engine._evaluate

            def evaluate(ctx, sid, prepared):
                if sid not in self.engine.seeds:
                    rows = prior(ctx,sid,prepared)
                    seed_policy = None
                else:
                    rows,seed_policy = self._recursive(ctx,sid,supplied,binding['stc_profile'])
                for row in rows:
                    require(row['origin']==self.base.FIXTURE,'NATIVE_ARTIFICIAL_EMISSION')
                    row.update(
                        production_profile=PROFILE, recursive_profile=seed_policy,
                        input_frequency='daily', output_schedule_profile=binding['schedule_profile'],
                        score_frequency='monthly_endpoint_sampling' if binding['schedule_profile']==MONTH else 'artificial_event_only',
                        quote_endpoint_assumed_available_at=ctx.cal[ctx.q['index']]['ready_at'],
                        history_boundary_status=supplied.history.status, history_boundary_ref=supplied.history.evidence_ref,
                        snapshot_coverage_start=supplied.history.coverage_start,
                        earlier_history_scope='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED',
                        seed_boundary_is_ipo=False, scope_input_fingerprint=supplied.supply_hash,
                        actual_published_at=None, actual_available_at=None,
                        availability_model_id=self.base.MODEL)
                    if row.get('seed_identity'):
                        row['seed_identity']['boundary_ref'] = supplied.history.evidence_ref
                        row['seed_identity']['profile'] = seed_policy
                        row['seed_identity_sha256']=self.native.mod.digest(row['seed_identity'])
                return rows

            self.engine._evaluate = evaluate
            try:
                return self.engine.calculate(p,scope)
            finally:
                del self.engine._evaluate

    def _recursive(self, ctx, sid, supplied, stc_profile):
        rec = self.engine.rec['records'][sid]
        seed = supplied.first_index
        if sid == STC and stc_profile is None:
            return self._empty(ctx,sid,supplied.prepared,'HELD','STC_NATIVE_START_PROFILE_NOT_SELECTED'),None
        chosen = STC_PROFILE if sid == STC else PROFILE
        if supplied.history.status==UNKNOWN:
            return self._empty(ctx,sid,supplied.prepared,'HELD','UNKNOWN_EARLIER_NATIVE_PREFIX'),chosen
        if seed is None or seed>ctx.q['index']:
            return self._empty(ctx,sid,supplied.prepared,'SOURCE_NULL','NO_NATIVE_OBSERVATION_BY_ENDPOINT'),chosen
        rows = self.engine.recursive.evaluate(rec,ctx,seed,self.engine.runtime)
        return [self.engine._normalize(row,ctx,sid,supplied.prepared) for row in rows],chosen

    def _empty(self, ctx, sid, prepared, status, reason):
        # Use the same structural form and type normalizer as fixed A62.
        row = dict(raw=None,status=status,reason_codes=[reason],dependency_locators=[],
                   latest_input_available_at=None,seed_identity=None,certificate=None)
        return [self.engine._normalize(dict(row,component_id=c),ctx,sid,prepared)
                for c in self.engine.catalog[sid]['components']]

    def calculate_fixed(self, supplied, schedules, sources=None):
        """Unchanged B56 selected-case mode, with old registered seeds."""
        require(type(supplied) is CandidateSupply, 'EXACT_CANDIDATE_SUPPLY')
        with self.native.mod.LOCK:
            return self.native.calculate(supplied.prepared,schedules,sources)
