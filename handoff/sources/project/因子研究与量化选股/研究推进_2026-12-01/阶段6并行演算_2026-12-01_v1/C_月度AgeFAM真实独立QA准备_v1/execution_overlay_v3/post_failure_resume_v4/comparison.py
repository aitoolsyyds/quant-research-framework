"""Same frozen comparison rules; only diagnostic map keys now str(k)."""
import math
from collections import Counter


class Comparison:
    def __init__(self):self.differences=[];self.counts=Counter();self.maximum=0.
    def compare(self,own,producer,path=''):
        if isinstance(own,dict)and isinstance(producer,dict):
            if set(own)!=set(producer):self.differences.append({'path':path,'key_difference':[sorted(map(str,set(own)-set(producer))),sorted(map(str,set(producer)-set(own)))]})
            for key in set(own)&set(producer):self.compare(own[key],producer[key],path+'.'+str(key))
        elif isinstance(own,list)and isinstance(producer,list):
            if len(own)!=len(producer):self.differences.append({'path':path,'lengths':[len(own),len(producer)]});return
            for i,(a,b)in enumerate(zip(own,producer)):self.compare(a,b,path+f'[{i}]')
        elif path.rsplit('.',1)[-1]in ('value','raw_value')and own is not None and producer is not None:
            diff=abs(float(own)-float(producer));self.maximum=max(self.maximum,diff);self.counts['numeric']+=1
            threshold=0. if path.startswith('age_')or path.startswith('age_diagnostics_')else 1e-12+1e-10*abs(float(own))
            if not(math.isfinite(float(own))and math.isfinite(float(producer)))or diff>threshold:self.differences.append({'path':path,'independent':own,'producer':producer,'difference':diff})
        else:
            self.counts['exact']+=1
            if type(own)is not type(producer)and own is not None and producer is not None:
                if not(isinstance(own,(int,float))and not isinstance(own,bool)and isinstance(producer,(int,float))and not isinstance(producer,bool)):
                    self.differences.append({'path':path,'types':[str(type(own)),str(type(producer))]});return
            if own!=producer:self.differences.append({'path':path,'independent':own,'producer':producer})
