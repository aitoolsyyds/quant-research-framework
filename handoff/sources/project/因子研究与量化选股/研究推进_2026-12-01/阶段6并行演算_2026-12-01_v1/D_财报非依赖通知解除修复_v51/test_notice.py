"""Replay the C63 artificial facts through the real D49 interface and D51 overlay."""
from calendar import monthrange
from copy import deepcopy
from datetime import date, timedelta
from fractions import Fraction as F
from pathlib import Path
import ast
import hashlib
import json
import os
import resource

import adapter as fixed

H = Path(__file__).resolve().parent
C63 = H.parent/'C_D49财报162跨日期独立验收_v63'
probe = C63/'probe_notice.py'
findings = C63/'notice_result.json'
tree = ast.parse(probe.read_text())
functions={'clock','next_weekday','vals','panel','add_report','request','revised'}
names={'IDS','PERIODS','CASH','OP'}
nodes=[n for n in tree.body if
       isinstance(n, ast.FunctionDef) and n.name in functions or
       isinstance(n, ast.Assign) and any(isinstance(k,ast.Name) and k.id in names for k in n.targets)]
p={'monthrange':monthrange,'date':date,'timedelta':timedelta}
exec(compile(ast.Module(body=nodes,type_ignores=[]),str(probe),'exec'),p)
cash, tenant=p['CASH'],p['IDS'][0]
doc=p['panel'](fixed.base)
newer=p['revised'](doc,'cashneq','2023-10-06','NEWER_FILING_LATER_REVOKED','VALID','5')
earlier=p['revised'](doc,'cashneq','2023-09-29','OLDER_FILING_LATE_RESOLUTION','VALID','6',
                     available_at='2023-11-08T21:00:00+00:00')
n={k:newer[k] for k in ('security_id','dimension','reportperiod','field')}
n.update(available_at='2023-11-07T21:00:00+00:00',locator='ARTIFICIAL:C63_REVIVAL_NOTICE',
         resolution_locator=earlier['locator'])
doc['notices'].append(n)
checks=[]
def check(label,condition):
    assert condition,label
    checks.append(label)
def calculate(d, at, name=cash):
    q=p['request'](name,at=at)
    return fixed.calculate(d,[q],expected_input_sha256=fixed.base.digest(d))[0][0]
def previous(d,at):
    fixed.base._visible_cell=fixed.original_select
    try:return calculate(d,at)
    finally:fixed.base._visible_cell=fixed.select_with_clearance
def ev(row):
    return [x['source_ref'] for x in row['used'] if x.get('field')=='cashneq']
before='2023-11-08T20:59:59+00:00'
attempt='2023-11-08T21:00:00+00:00'
old=previous(doc,attempt)
reported=json.loads(findings.read_text())['details']['notice']
check('unchanged frozen selector reproduces C63 failure',reported['revived'] and old['raw_value']==F(5,359))
prev=calculate(doc,before)
check('notice active before candidate effective clock',prev['state']=='HELD' and
      all(earlier['locator'] not in x['version_locators'] for x in ev(prev)))
after=calculate(doc,attempt)
check('older filing unable to revive the suspended value',after['state']=='HELD' and after['raw_value'] is None)
check('includes rejected candidate and notice at actual clearance clock',
      after['latest_input_available_at']==attempt and any(
       n['locator'] in x['notice_locators'] and earlier['locator'] in x['version_locators']
       and x['selection_reason']=='NOTICE_CLEARANCE_CANDIDATE_NOT_SELECTED_AT_OWN_CLOCK' for x in ev(after)))
check('rejected candidate does not gain authority at a later decision',
      calculate(doc,'2023-11-20T21:00:00+00:00')['state']=='HELD')

legal=deepcopy(doc)
correction=p['revised'](legal,'cashneq','2023-11-09','VALID_LATER_CORRECTION','VALID','41')
nfix=legal['notices'][0]
nfix['resolution_locator']=correction['locator']
resolve=correction['available_at']
held=calculate(legal,'2023-11-10T20:59:59+00:00')
live=calculate(legal,resolve)
check('legitimate correction still unavailable before effective time',held['state']=='HELD')
check('exact valid later filing restores documented correction only',live['raw_value']==F(41,359)
      and live['latest_input_available_at']==resolve and any(
       x['selection_reason']=='LATEST_FILING_AFTER_VERIFIED_NOTICE_CLEARANCE'
       and x['version_locators']==[correction['locator']] and nfix['locator'] in x['notice_locators'] for x in ev(live)))
unresolved=deepcopy(legal);unresolved['notices'][0]['resolution_locator']=None
check('unresolved notice ignores newer healthy filing',calculate(unresolved,resolve)['state']=='HELD')
repeat=deepcopy(legal)
later=dict(nfix,available_at='2023-11-14T21:00:00+00:00',
           locator='ARTIFICIAL:C63_FOLLOWUP_NOTICE',resolution_locator=None)
repeat['notices'].append(later)
check('future followup notice leaves earlier restored row unchanged',calculate(repeat,resolve)==live)
second=calculate(repeat,later['available_at'])
check('second notice independently re-suspends a cleared field',second['state']=='HELD' and
      any(later['locator'] in x['notice_locators'] for x in ev(second)))
conflict=deepcopy(legal)
p['revised'](conflict,'cashneq','2023-11-09','SAME_DAY_CLASH','VALID','43')
check('same-day ambiguous clearing filing cannot lift notice',calculate(conflict,resolve)['state']=='HELD')
late_bad=deepcopy(legal)
p['revised'](late_bad,'cashneq','2023-11-13','LATEST_BAD','REJECTED_QUALITY',None)
check('cleared notice does not allow fallback after bad later vintage',
      calculate(late_bad,'2023-11-14T21:00:00+00:00')['state']=='HELD')
check('unrelated source unaffected',calculate(legal,resolve,p['OP'])==calculate(dict(legal,notices=[]),resolve,p['OP']))
flipped=deepcopy(repeat);flipped['vintages'].reverse();flipped['notices'].reverse()
check('notice and vintage reorder preserve exact evidence', calculate(flipped,later['available_at'])==second)
check('actual release and actual publication unknown',live['actual_available_at'] is None
      and live['actual_published_at'] is None and live['origin']=='ARTIFICIAL')
def compact(row):
    return dict(value=str(row['raw_value']),state=row['state'],reason=row['reason'],
                clock=row['latest_input_available_at'],references=ev(row))
report=dict(status='PASS_NOTICE_CLEARANCE_ARTIFICIAL_ONLY',PID=os.getpid(),checks=checks,
    original_revival=compact(old),before_clearance=compact(prev),after_failed_clearance=compact(after),
    valid_later_clearance=compact(live),followup_suspension=compact(second),
    frozen_C63_evidence_sha256=hashlib.sha256(findings.read_bytes()).hexdigest(),
    C63_fixture_source_sha256=hashlib.sha256(probe.read_bytes()).hexdigest(),
    project_public_core_read_bytes=sum(x['bytes'] for x in fixed.base.B36.PUBLIC_READS),
    peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    real_body_reads=0,old_result_values_read=0,efficacy_runs=0)
with (H/'result.json').open('x',encoding='utf-8') as fh:json.dump(report,fh,ensure_ascii=False,indent=2);fh.write('\n')
print(json.dumps(dict(PID=report['PID'],checks=len(checks),old=str(old['raw_value']),
      repaired=after['state'],legitimate=str(live['raw_value']),followup=second['state'])))
