"""Candidate adapters joining frozen strict History2 to role-scoped snapshot proofs."""
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
import gzip
import hashlib
import io
import json
from pathlib import Path
from types import FunctionType, MappingProxyType

HERE=Path(__file__).resolve().parent
VALIDATION=HERE.parent/'validation'
WITNESS=VALIDATION/'history2_snapshot_witness_v1'
SNAPSHOT='fe4889672a47af700adcab107135d0059c1d7d637262e55dda48d7da551d159c'
READY_SHA='b9b3bcd9419880b8c3ce540f28f1aa31dcd1784b1e1c7e4a908196575a69abe5'
VERSION='HISTORY2_STRICT_FIXED_SNAPSHOT_WITNESS_CANDIDATE_V1'
POLICY='D24_C68_MONTHEND_MEMBERSHIP_FINANCIAL_ASOF_STRICT_NEXT_CLOSE'
ABSENT='SNAPSHOT_NO_ARY_CANDIDATE_VISIBLE_IN_ROLE_WINDOW'
CARRIER_NULL='SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER'
CARRIER_UNPROVED='HELD_UNPROVED_ARY_HISTORY'
COHORT_UNPROVED='HELD_UNKNOWN_RD_COHORT'
NATIVE=('revenue','rnd')
MEAN='OSAP:2026.10:MeanRankRevGrowth'
RD='OSAP:2026.10:RDAbility'


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def own_at(value):
    at=datetime.fromisoformat(value) if isinstance(value,str) else value
    require(isinstance(at,datetime) and at.utcoffset() is not None,'EXPLICIT_OWN_MODEL_ASOF')
    return at


def period(value):
    t=str(value)
    return int(t[:4])*12+int(t[5:7])-1


def role_months(node, role):
    require(role in ('CARRIER','RD_COHORT'),'DECLARED_ROLE')
    yyyy,mm=int(node[8:12]),int(node[12:14])
    require(node==f'HISTORY:{yyyy:04d}{mm:02d}' and 1<=mm<=12,'DECLARED_NODE')
    n=yyyy*12+mm-1
    grid=(n-17,n-6) if role=='CARRIER' else (n-6,n-6)
    return tuple(f'{y:04d}-{m+1:02d}' for y,m in (divmod(v,12) for v in grid))


def clone(fn, **names):
    """Bind one invocation without mutating the frozen function or its module."""
    g=dict(fn.__globals__,**names)
    return FunctionType(fn.__code__,g,fn.__name__,fn.__defaults__,fn.__closure__)


@dataclass(frozen=True)
class Proof:
    native: str
    node: str
    role: str
    at: datetime
    months: tuple
    snapshot: str
    locator: str


class ProofBook:
    def __init__(self, proofs, snapshot, origin):
        require(origin in ('REAL','ARTIFICIAL'),'EXPLICIT_ORIGIN')
        p={}
        for proof in proofs:
            key=(proof.native,proof.node,proof.role)
            require(key not in p and proof.snapshot==snapshot and proof.months==role_months(proof.node,proof.role)
                    and (proof.native.startswith('SHARADAR:') or origin=='ARTIFICIAL' and proof.native.startswith('ARTIFICIAL:')),
                    'EXACT_WITNESS_IDENTITY')
            p[key]=proof
        self.origin=origin
        self.snapshot=snapshot
        self._proofs=MappingProxyType(p)

    def find(self, sid, node, role, at):
        proof=self._proofs.get((sid,node,role))
        return proof if proof and proof.at==own_at(at) else None


def verified(p,pin):
    raw=p.read_bytes()
    require(str(p)==pin['path'] and len(raw)==pin['bytes'] and hashlib.sha256(raw).hexdigest()==pin['sha256'],
            'ACCEPTED_WITNESS_PIN')
    return raw


def accepted_book():
    p=WITNESS/'READY.json'
    raw=p.read_bytes()
    require(hashlib.sha256(raw).hexdigest()==READY_SHA,'EXACT_ROOT_ACCEPTED_WITNESS_READY')
    ready=json.loads(raw)
    require(ready['source_scope']=='FIXED_PURCHASED_SNAPSHOT_ONLY' and ready['formal_rows_changed']==0
            and ready['readback']['exit']==ready['producer']['exit']==0 and ready['production_scope_keys']==5190,
            'ROOT_ACCEPTED_INPUT_SCOPE')
    pin=ready['outputs']['witnesses.jsonl.gz']
    path=WITNESS/'actual_v1/witnesses.jsonl.gz'
    payload=verified(path,pin)
    out=[]
    with gzip.GzipFile(fileobj=io.BytesIO(payload)) as f:
        for line in f:
            row=json.loads(line)
            if row['status']!=ABSENT:
                continue
            sid,node,role=(row[k] for k in ('native','node','role'))
            require(row['scope']=='FIXED_PURCHASED_SNAPSHOT_ONLY' and row['snapshot_file_id']==SNAPSHOT
                    and row['actual_publication'] is None and not row['evidence']
                    and row['witness_id']=='|'.join((sid,node,role)), 'EXACT_FIXED_SNAPSHOT_ABSENCE')
            out.append(Proof(sid,node,role,own_at(row['model_asof']),tuple(row['months']),SNAPSHOT,
                             f'SNAPSHOT_WITNESS:{pin["sha256"]}:{row["witness_id"]}:{row["evidence_sha"]}'))
    require(Counter(p.role for p in out)=={'CARRIER':1852,'RD_COHORT':29351},'EXPECTED_WITNESS_ROLE_COUNTS')
    return ProofBook(out,SNAPSHOT,'REAL')


def bind_provider(base, book):
    """Subclass the pinned D87 provider without changing existing field or notice selectors."""
    class WitnessProvider(base):
        def __init__(self, *args, input_snapshot, **kwargs):
            super().__init__(*args,**kwargs)
            require(self.roster.origin==book.origin and input_snapshot==book.snapshot,
                    'PROVIDER_WITNESS_SCOPE_MISMATCH')
            self.witness_refs={}

        def absence(self, key, sid, role):
            n=self._node(key)
            require(sid in self.roster.positions and n['key']==key and n['policy']==POLICY,
                    'OWN_ROSTER_NODE_AND_POLICY')
            p=book.find(sid,key,role,n['asof_at'])
            if p:
                self.witness_refs[(key,sid,role)]=p.locator
            return p

        def carrier_period(self,key,sid):
            rp,state=super().carrier_period(key,sid)
            if rp is None and state==CARRIER_UNPROVED and self.absence(key,sid,'CARRIER'):
                return None,CARRIER_NULL
            return rp,state

        def current_cohort_period(self,key,sid):
            n=self._node(key)
            at=own_at(n['asof_at'])
            if any(self._possible(r,at) for r in self.unscoped.get(sid,())):
                return None,COHORT_UNPROVED
            rr=[rp for rp in self.possible_periods(key,sid) if str(rp)[:7]==role_months(key,'RD_COHORT')[0]]
            return decide_current(rr,lambda:self.absence(key,sid,'RD_COHORT'))

        def release_cohort(self,anchor,key,sid):
            require(any(u['anchor']==anchor and u['use']=='C68_TARGET_ARY_CARRIER_MEMBERSHIP'
                        and u['source']==RD for u in self.roster.nodes[key]['uses']), 'DECLARED_RD_TARGET_CARRIER_ONLY')
            rp,state=self.carrier_period(key,sid)
            if rp is None:
                return dict(state=state,cohort=None)
            y,m=divmod(period(rp)+6,12)
            cohort=f'HISTORY:{y:04d}{m+1:02d}'
            require(any(u['anchor']==anchor and u['use']=='POSSIBLE_RELEASE_PLUS6_COHORT'
                        for u in self.roster.nodes[cohort]['uses']), 'DECLARED_RD_RELEASE_COHORT_ONLY')
            pair=self.check_native_rd_pair(sid,{f:self.report(key,sid,rp,f) for f in NATIVE})
            if any(v['state'] not in ('VALID','SOURCE_MISSING') for v in pair.values()):
                return dict(state='HELD_UNRESOLVED_RD_TARGET_CARRIER',cohort=None,candidate_cohort=cohort,
                            reportperiod=rp,target_carrier_cells=pair)
            return dict(state=state,cohort=cohort,reportperiod=rp,target_carrier_cells=pair,
                        cohort_cutoff=self._node(cohort)['asof_at'])
    return WitnessProvider


def decide_current(reports, absence):
    if len(reports)>1:
        return None,'HELD_AMBIGUOUS_RD_COHORT'
    if reports:
        return reports[0],None
    return (None,None) if absence() else (None,COHORT_UNPROVED)


def held_gamma(reason):
    return dict(state=reason,value=None,gammas=[],annual_inputs=[])


def producer_supply(base):
    class WitnessSupply(base):
        def rdcohort(self,m):
            if m in self.rd_memo:
                return self.rd_memo[m]
            key=self._key(m)
            require(key in self.anchor['candidate_rd_cohorts'],'EXACT_DECLARED_RD_COHORT')
            pool,error,clocks=self.pool(m)
            refs=[]
            current={}
            for sid in pool:
                rp,why=self.p.current_cohort_period(key,sid)
                if why:
                    error=error or why
                    continue
                if rp is None:
                    continue
                pair=self.p.check_native_rd_pair(sid,{f:self.p.report(key,sid,rp,f) for f in NATIVE})
                row,used=self._row(key,sid,rp,pair)
                refs.extend(used)
                kernel=self.math.k
                if kernel.structure(row)!='VALID_CARRIER':
                    error=error or COHORT_UNPROVED
                elif kernel.ratio_current(row)[1].startswith('HELD'):
                    error=error or 'HELD_UNKNOWN_RD_QUANTILE_POOL'
                current[sid]=[row]

            def gamma(_projected, target):
                sid=target['security_id']
                rows,why,used=self.history(m,sid)
                if why:
                    return held_gamma(why)
                found=[r for r in rows if r['reportperiod']==target['reportperiod']]
                if len(found)!=1:
                    return held_gamma('HELD_ANNUAL_TARGET_AMBIGUOUS')
                answer=self.math.k.rd_case(rows,found[0])
                consumed={leaf['ordinal'] for annual in answer['annual_inputs'] for leaf in annual['input_cells']}
                refs.extend(r for r in used if r['locator'] in consumed)
                return answer

            rows=[] if error else clone(self.math.k.rd_cohort,rd_case=gamma)(current,pool,m)
            self.qa[key]=dict(rd_reference_eligible=len(pool),cohort_state=error,
                              current_rows=len(current),profile=VERSION)
            self.rd_memo[m]=({r['security_id']:r for r in rows},error,refs,clocks)
            self.memo.clear()
            return self.rd_memo[m]
    return WitnessSupply


def production_entry(calculate):
    namespace=calculate.__globals__
    base=namespace['FeatureEnvelope']
    class VersionedEnvelope(base):
        def _base(self,*args,**kwargs):
            row=super()._base(*args,**kwargs)
            return dict(row,base_project_version=row['project_version'],
                        project_version=row['project_version']+'+'+VERSION,context_version=VERSION)
    candidate=clone(calculate,Supply=producer_supply(namespace['Supply']),FeatureEnvelope=VersionedEnvelope)

    def calculate_with_evidence(provider, plan, math, **kwargs):
        require(hasattr(provider,'witness_refs'),'WITNESS_PROVIDER_REQUIRED')
        provider.witness_refs.clear()
        result,evidence=candidate(provider,plan,math,**kwargs)
        refs=[dict(node=k[0],native=k[1],role=k[2],locator=v)
              for k,v in sorted(provider.witness_refs.items())]
        return result,dict(engine=evidence,absence_witnesses=refs,profile=VERSION)
    return calculate_with_evidence
