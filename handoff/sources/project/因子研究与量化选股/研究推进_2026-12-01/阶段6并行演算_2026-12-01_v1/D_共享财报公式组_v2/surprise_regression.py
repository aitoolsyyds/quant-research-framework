"""Artificial original-source pandas reference; no real data input."""
import json,sys
from pathlib import Path
from fractions import Fraction
import numpy as np
import pandas as pd
from calculator import InputState
P=Path(__file__).resolve().parent

def original_reference(rd,oldrd,sale=100,assets=100,oldassets=100):
    df=pd.DataFrame({'xrd':[rd],'xrd_lag12':[oldrd],'revt':[sale],'at':[assets],'at_lag12':[oldassets]},dtype='float64')
    with np.errstate(all='ignore'):
        c1=df.xrd/df.revt>0;c2=df.xrd/df['at']>0;c3=df.xrd/df.xrd_lag12>1.05;c4=(df.xrd/df['at'])/(df.xrd_lag12/df.at_lag12)>1.05
    c5=df.xrd.notna();c6=df.xrd_lag12.notna();df['signal']=np.nan
    df.loc[c1&c2&c3&c4&c5&c6,'signal']=1
    df.loc[df.signal.isna()&c5&c6,'signal']=0
    value=df.signal.iloc[0]
    return None if pd.isna(value)else int(value)

class Fixture:
    def __init__(self,rd,oldrd,sale=100,assets=100,oldassets=100):
        self.values={('rnd',0):rd,('rnd',12):oldrd,('revenue',0):sale,('assets',0):assets,('assets',12):oldassets}
    def value(self,field,lag=0,**unused):
        x=self.values[field,lag]
        if x is None:raise InputState('SOURCE_MISSING:'+field)
        return Fraction(x)

if __name__=='__main__':
    module=__import__('calculator_v3'if '--v3'in sys.argv else'calculator')
    fixtures=[(0,0,100,100,100),(10,0,100,100,100),(0,10,100,100,100),(6,5,60,120,100),(8,5,60,120,100),(10,0,100,100,-100),(5,3,None,100,100),(None,3,100,100,100)]
    results=[]
    for args in fixtures:
        expected=original_reference(*args)
        try:actual=module.calculate('SurpriseRD',Fixture(*args));actual=int(actual)
        except InputState as e:
            actual=None
            if expected is not None:raise AssertionError('source='+str(expected)+' candidate='+e.code+' fixture='+str(args))
        assert actual==expected,(args,actual,expected)
        results.append({'artificial_args':args,'source_pandas':expected,'actual':actual})
    name='surprise_regression_v3.json'if '--v3'in sys.argv else'surprise_regression_v2.json'
    (P/name).write_text(json.dumps({'status':'PASS','checks':len(results),'results':results,'numpy':np.__version__,'pandas':pd.__version__,'paid_cache_read':False},indent=2)+'\n');print('PASS',len(results))
