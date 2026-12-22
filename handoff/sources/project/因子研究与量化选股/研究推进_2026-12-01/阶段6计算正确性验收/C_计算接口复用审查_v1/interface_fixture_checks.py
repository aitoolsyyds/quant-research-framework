"""Artificial metadata boundary examples only. Not the future production dispatcher."""
import json,re,hashlib
from datetime import date,datetime,timezone
from decimal import Decimal
from pathlib import Path
D=Path(__file__).resolve().parent
checks=[]
def require(condition,reason):
    if not condition:raise ValueError(reason)
def clock(value):
    d=datetime.fromisoformat(value.replace('Z','+00:00'));require(d.tzinfo is not None and d.utcoffset() is not None,'naive');return d.astimezone(timezone.utc)
def period(value,kind):
    if kind=='month':
        require(bool(re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',value)),'month');date(int(value[:4]),int(value[4:]),1)
    elif kind=='day':
        require(bool(re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',value)),'day');date.fromisoformat(value)
    else:
        require(bool(re.fullmatch(r'[0-9]{4}-W[0-9]{2}',value)),'week');date.fromisocalendar(int(value[:4]),int(value[-2:]),1)
def reject(name,fn):
    try:fn()
    except (ValueError,TypeError):checks.append(name);return
    raise AssertionError(name+' unexpectedly accepted')
for name,fn in [('month13',lambda:period('202013','month')),('floatcoercionmonth',lambda:period('202310.0','month')),('unicodeperiod',lambda:period('2023١٠','month')),('badleapday',lambda:period('2023-02-29','day')),('badISOweek',lambda:period('2021-W53','week')),('naiveclock',lambda:clock('2020-02-03T21:00:01'))]:reject(name,fn)
period('2020-W53','week');period('2020-02-29','day');period('202001','month');require(clock('2020-02-03T21:00:01Z').month==2,'delayed clock');checks.append('validdailyweeklymonthly+delayedperiodlabel_not_clockmonth')
require(clock('2020-02-03T21:00:01Z')==clock('2020-02-04T08:00:01+11:00'),'timezone normalization');checks.append('aware clocks compare UTC')
def timing(latest,signal,basis,model,value):
    if latest is None:return 'MISSING_AVAILABILITY'
    if basis!='actual_verified':require(bool(model),'explicit model')
    if clock(latest)>clock(signal):return 'INPUT_NOT_YET_AVAILABLE'
    return 'VALID' if value is not None else 'MISSING_INPUT'
require(timing('2020-02-03T21:00:01Z','2020-02-03T21:00:01Z','approved_assumed_clock','fixture-model',Decimal(0))=='VALID','inclusive boundary');checks.append('availability <=signal;zero valid')
require(timing('2020-02-03T21:00:02Z','2020-02-03T21:00:01Z','actual_verified',None,1)=='INPUT_NOT_YET_AVAILABLE','future');checks.append('future row invalid retained,notdrop')
reject('assumed needsmodel',lambda:timing('2020-02-03T21:00:01Z','2020-02-03T21:00:01Z','approved_assumed_clock',None,1))
def projection(actual,allowed):require(set(actual)<=set(allowed),'positive whitelist')
reject('unexpected label projection',lambda:projection(['close','future_return'],['close','date']))
reject('samecolumn unknown futurealias',lambda:projection(['close','outcome_innocent_name'],['close','date']))
checks.append('allnonwhitelistfieldsfailnotonlynameblacklist')
components=['macd','signal','hist'];rows=[{'component_id':c,'raw_value':0,'direction':None,'score':None}for c in components];require(len(rows)==3 and all(x['score'] is None for x in rows),'components');checks.append('multicomponent+zero+noautomaticdirection_score')
expected={'SHARADAR:1','SHARADAR:2'};inputrows=[{'security_id':'SHARADAR:1','raw_value':None},{'security_id':'SHARADAR:2','raw_value':0}];require({x['security_id']for x in inputrows}==expected,'roster incl invalid');checks.append('cohortcomplete includes invalid values;finite-subsetpolicyseparate')
reject('equal count wrong roster',lambda:require({'SHARADAR:1','SHARADAR:3'}==expected,'members mismatch'))
def sharedmath(version,params,unit,clockmodel,missing):return hashlib.sha256(json.dumps([version,params,unit,clockmodel,missing],sort_keys=True).encode()).hexdigest()
require(sharedmath('v1',{'N':14},'dailybars','m1','gapreset')!=sharedmath('v1',{'N':14},'dailybars','m1','propagateNaN'),'variant');checks.append('gapreset vs sourceNaN distinct binding')
require(sharedmath('v1',{'N':14},'dailybars','m1','gapreset')!=sharedmath('v1',{'N':14},'weeklybars','m1','gapreset'),'frequency');checks.append('frequency not blind reuse')
result={'status':'PASS_ARTIFICIAL_INTERFACE_BOUNDARY_EXAMPLES_ONLY','checks':checks,'count':len(checks),'source_data_body_reads':0,'real_factor_computations':0,'old_kernel_executions':0,'not_proved':['productiondispatcher behavior','actual reader guard integration','statefulchunk numerical invariance','sourceC NaN/unstable/seed equivalence'],'fixture_not_production_validator':True}
(D/'interface_fixture_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':result['status'],'count':len(checks)}))
