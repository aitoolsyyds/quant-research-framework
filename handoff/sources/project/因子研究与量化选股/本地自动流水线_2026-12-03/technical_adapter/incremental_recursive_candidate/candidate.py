"""Reuse frozen numeric trajectories. The endpoint evaluator still owns causal inputs and wire."""
from collections import Counter
from contextlib import contextmanager
import ctypes
import struct


def pack(values):
    return struct.pack(f'>{len(values)}d',*values)


class Reuse:
    def __init__(self,rt,checked):
        self.rt=rt
        self.checked=checked
        self.trajectories={}
        self.counts=Counter()

    def get(self,name,values,build):
        encoded=pack(values)
        saved=self.trajectories.get(name)
        if saved is not None and saved[0].startswith(encoded):
            self.counts[name[0]+'_hits']+=1
            return saved[1]
        self.counts[name[0]+'_builds']+=1
        self.counts[name[0]+'_bars']+=len(values)
        result=build()
        # A changed prefix is recomputed rather than reading prior state.
        self.trajectories[name]=(encoded,result)
        return result

    def ht(self,values,kind,key):
        rt=self.rt
        def build():
            for alias,source in [('frozen_dependencies','HT_frozen'),('phase_domain_v19','HT_domain')]:
                rt.module(alias,self.checked(rt.b['named'][source]))
            return rt.named('HT_full').compute(values,kind)
        z=self.get(('ht',kind,key[:-1]),values,build)
        n=len(values)
        if z['outputs'][n-z['lookback']-1]['ordinal']!=n-1:
            raise ValueError('HT_EXACT_PREFIX_OUTPUT')
        return dict(z,outputs=z['outputs'][:n-z['lookback']],states=z['states'][:n-z['start']])

    def stc(self,values,parameters,key):
        rt=self.rt
        profile=tuple(sorted(parameters.items()))
        z=self.get(('stc',profile,key[:-1]),values,
                   lambda:rt.named('STC_kernel').certified(values,**parameters,bits=256))
        end=len(values)-1
        failed=z.get('failed_output_ordinal')
        if failed is not None and failed<=end:
            endpoint=z
        else:
            n=end-z['lookback']+1
            endpoint=dict(state='CERTIFIED', outputs=z['outputs'][:n], certificates=z['certificates'][:n],
                          first_branches=z['first_branches'][:n+parameters['cycle']-1])
            if n<1 or len(endpoint['outputs'])!=n or len(endpoint['certificates'])!=n:
                raise ValueError('STC_EXACT_PREFIX_OUTPUT')
        rt.module('interval_export',self.checked(rt.b['named']['STC_interval']))
        return rt.named('STC_export').endpoint(endpoint)

    def rsi(self,values):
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
            return outputs
        z=self.get(('rsi',14),values,build)
        return z[len(values)-15]


@contextmanager
def using_reuse(api):
    rt=api.engine.runtime
    pool=Reuse(rt,api.engine.recursive.checked)
    names=('ht','stc','rsi')
    old={name:rt.__dict__[name] for name in names if name in rt.__dict__}
    try:
        for name in names:
            setattr(rt,name,getattr(pool,name))
        yield pool
    finally:
        for name in names:
            if name in old:
                setattr(rt,name,old[name])
            else:
                delattr(rt,name)
