"""Exact prefix retrieval from isolated numeric trajectories."""
from collections import Counter
from contextlib import contextmanager
from copy import copy
import ctypes
from dataclasses import dataclass
import math
import struct


@dataclass(frozen=True)
class Scope:
    native: int
    namespace: int
    origin: str
    prepared_snapshot: str
    calendar_id: str
    role: str
    profile: str


def endpoint_scope(api,boundary,provenance,profile):
    if (boundary.origin!=api.origin or provenance['origin']!=api.origin or boundary.namespace!=1
            or type(boundary.native_id) is not int or boundary.native_id<=0
            or profile!='PRICE265_NATIVE_HISTORY_ASOF_XNAS_DAILY_V1_CANDIDATE'):
        raise ValueError('EXACT_RECURSIVE_NUMERIC_SCOPE')
    return Scope(boundary.native_id,boundary.namespace,api.origin,
                 provenance['snapshot']+'_'+api.mod.digest(provenance),provenance['calendar_id'],'close',profile)


class Reuse:
    def __init__(self,rt,checked,scope):
        if type(scope) is not Scope or scope.role!='close':
            raise ValueError('EXACT_RECURSIVE_NUMERIC_SCOPE')
        self.rt=rt
        self.checked=checked
        self.scope=scope
        self.trajectories={}
        self.counts=Counter()

    def require_scope(self,scope):
        if scope!=self.scope:
            raise ValueError('RECURSIVE_NUMERIC_SCOPE_CHANGED')

    def check_key(self,key):
        s=self.scope
        if (type(key) is not tuple or len(key)!=5 or key[:3]!=(f'SHARADAR:{s.native}',s.prepared_snapshot,s.calendar_id)
                or type(key[3]) is not int or type(key[4]) is not int or not 0<=key[3]<=key[4]):
            raise ValueError('RECURSIVE_NUMERIC_ENDPOINT_KEY')

    def get(self,name,values,build):
        # B28 receives typed close values. Other numeric types remain lawful
        # input for the original mathematical kernel and never enter this cache.
        if not all(type(v) is float and math.isfinite(v) for v in values):
            self.counts[name[0]+'_uncached_non_float']+=1
            return build()
        encoded=struct.pack(f'>{len(values)}d',*values)
        identity=(self.scope,name)
        saved=self.trajectories.get(identity)
        if saved is not None and saved[0].startswith(encoded):
            self.counts[name[0]+'_hits']+=1
            return saved[1]
        self.counts[name[0]+'_builds']+=1
        self.counts[name[0]+'_bars']+=len(values)
        result=build()
        self.trajectories[identity]=(encoded,result)
        return result

    def ht(self,values,kind,key):
        self.check_key(key)
        if kind not in ('HT','MAMA') or len(values)<(64 if kind=='HT' else 33):
            raise ValueError('HT_MINIMUM_OR_KIND')
        rt=self.rt
        def build():
            for alias,source in [('frozen_dependencies','HT_frozen'),('phase_domain_v19','HT_domain')]:
                rt.module(alias,self.checked(rt.b['named'][source]))
            return rt.named('HT_full').compute(values,kind)
        z=self.get(('ht',kind,key[:-1]),values,build)
        n=len(values)
        outputs,states=n-z['lookback'],n-z['start']
        if (not 1<=outputs<=len(z['outputs']) or not 1<=states<=len(z['states'])
                or z['outputs'][outputs-1]['ordinal']!=n-1 or z['states'][states-1]['ordinal']!=n-1):
            raise ValueError('HT_EXACT_PREFIX_OUTPUT_AND_STATE')
        return dict(z,outputs=z['outputs'][:outputs],states=z['states'][:states])

    def stc(self,values,parameters,key):
        self.check_key(key)
        if parameters!={'fast':23,'slow':50,'cycle':10} or len(values)<68:
            raise ValueError('STC_EXACT_PROFILE_AND_MINIMUM')
        rt=self.rt
        profile=tuple(sorted(parameters.items()))
        z=self.get(('stc',profile,key[:-1]),values,
                   lambda:rt.named('STC_kernel').certified(values,**parameters,bits=256))
        end=len(values)-1
        failed=z.get('failed_output_ordinal')
        lookback=z['lookback']
        if lookback!=67:
            raise ValueError('STC_EXACT_FROZEN_LOOKBACK')
        if z['state']=='RANGE_BRANCH_UNCERTIFIED':
            if (type(failed) is not int or failed!=lookback+len(z['outputs'])
                    or len(z['outputs'])!=len(z['certificates']) or 'unresolved_range' not in z):
                raise ValueError('STC_FAILURE_BAR_ORDINAL_CONTRACT')
        elif z['state']!='CERTIFIED' or failed is not None:
            raise ValueError('STC_UNKNOWN_TRAJECTORY_STATE')
        if failed is not None and failed<=end:
            # The frozen failed exporter consumes these three fields only.
            endpoint={k:z[k] for k in ('state','failed_output_ordinal','unresolved_range')}
        else:
            n=end-lookback+1
            endpoint=dict(state='CERTIFIED',outputs=z['outputs'][:n],certificates=z['certificates'][:n],
                          first_branches=z['first_branches'][:n+parameters['cycle']-1])
            if len(endpoint['outputs'])!=n or len(endpoint['certificates'])!=n or len(endpoint['first_branches'])!=n+9:
                raise ValueError('STC_EXACT_PREFIX_OUTPUT')
        rt.module('interval_export',self.checked(rt.b['named']['STC_interval']))
        return rt.named('STC_export').endpoint(endpoint)

    def rsi(self,values):
        if len(values)<15:
            raise ValueError('RSI_MINIMUM_15_CLOSES')
        rt=self.rt
        def build():
            if not hasattr(rt,'rsi_oracle'):
                rt.rsi_oracle=rt.named('RSI_reference').PinnedRSIOracle(rt.b['RSI_policy'])
            n=len(values)
            inputs=(ctypes.c_double*n)(*values)
            outputs=(ctypes.c_double*n)()
            begin,count=ctypes.c_int(),ctypes.c_int()
            code=rt.rsi_oracle.lib.rsi(0,n-1,inputs,14,ctypes.byref(begin),ctypes.byref(count),outputs)
            if code!=0 or begin.value!=14 or count.value!=n-14:
                raise ValueError('PINNED_RSI_RETURN_SHAPE')
            return outputs,count.value
        values_at,count=self.get(('rsi',14),values,build)
        index=len(values)-15
        if not 0<=index<count:
            raise ValueError('RSI_EXACT_AVAILABLE_OUTPUT_INDEX')
        return values_at[index]


@contextmanager
def using_reuse(api,scope):
    rt=api.engine.runtime
    numeric=copy(rt)
    numeric.modules={}
    numeric.__dict__.pop('rsi_oracle',None)
    pool=Reuse(numeric,api.engine.recursive.checked,scope)
    installed=[]
    sentinel=object()
    with api.mod.LOCK:
        try:
            for name in ('ht','stc','rsi'):
                original=vars(rt).get(name,sentinel)
                replacement=getattr(pool,name)
                if isinstance(getattr(original,'__self__',None),Reuse):
                    raise ValueError('RECURSIVE_REUSE_ALREADY_ACTIVE')
                setattr(rt,name,replacement)
                installed.append((name,original,replacement))
            yield pool
        finally:
            for name,original,replacement in reversed(installed):
                if vars(rt).get(name) is replacement:
                    if original is sentinel:
                        delattr(rt,name)
                    else:
                        setattr(rt,name,original)
