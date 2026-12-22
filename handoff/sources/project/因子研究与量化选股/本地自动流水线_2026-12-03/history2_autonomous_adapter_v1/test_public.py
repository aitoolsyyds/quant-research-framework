"""Exercise the frozen production entry and independent selector on artificial amounts."""
from datetime import datetime,date
from decimal import Decimal
from types import SimpleNamespace
import json
from pathlib import Path
import sys

from adapter import Proof, ProofBook, CARRIER_NULL, COHORT_UNPROVED, MEAN, RD, SNAPSHOT, VERSION, accepted_book, role_months
from entry import independent_reference, producer_runtime

CUT='2021-06-01T21:00:00+00:00'
TARGET='HISTORY:202105'
SNAP='ARTIFICIAL_CANDIDATE_TEST'
N1,N2,N3=[f'SHARADAR:{n}' for n in (101,202,303)]
CHECKS=[]


def check(ok,name):
    assert ok,name
    CHECKS.append(name)


def proof(sid,node,role,at=CUT):
    return Proof(sid,node,role,datetime.fromisoformat(at),role_months(node,role),SNAP,'TEST:'+sid+':'+role)


def test_producer():
    book=ProofBook([proof(N1,TARGET,'CARRIER'),proof(N2,TARGET,'RD_COHORT')],SNAP,'ARTIFICIAL')
    provider,month,service,legacy,math=producer_runtime(book)
    d83=Path(legacy['code']['predictors']['path']).parents[1]
    candidates=list(d83.glob('D_History2四锚点生产接入_v83/test_history2.py'))
    assert len(candidates)==1
    sys.path.insert(0,str(candidates[0].parent))
    try:
        from test_history2 import fixture,scope
    finally:
        sys.path.pop(0)
    facade=SimpleNamespace(components=service.components,BoundReader=service.BoundReader,NodeRoster=service.NodeRoster,
                           HistoryProvider=lambda *args:provider(*args,input_snapshot=SNAP))
    pilot=json.loads(Path(legacy['prepared_readset']['path']).read_bytes())
    a=scope()['anchors']['202105']
    task=dict(period='202105',target_node=a['target_node'],ranks=a['ranks'],
              candidate_rd_cohorts=a['candidate_rd_cohorts'],target_count=2,output_ids=a['output_ids'],
              clock=a['signal'],delayed=a['delayed_node']['date_key'],observation='2021-05-31')
    def compute(p):
        rows,receipt=month(task,p)
        assert len(rows)==4 and receipt['profile']==VERSION
        assert all(x['project_version']==x['base_project_version']+'+'+VERSION for x in rows)
        return {(x['source_id'],x['security_id']):x for x in rows},receipt
    p=fixture(pilot,facade)
    by,receipt=compute(p)
    check(by[MEAN,N1]['raw_value']==Decimal(2) and by[MEAN,N3]['raw_value']==Decimal(3),'FROZEN_RANK_2_AND_3')
    check(by[RD,N1]['value_status']=='FINITE' and abs(by[RD,N1]['raw_value'])<Decimal('1e-60')
          and by[RD,N3]['reason']=='NOT_TOP_ANNUAL_COHORT_TERCILE','FROZEN_RD_LITERAL_ZERO_AND_LOW_TERCILE')
    check(not receipt['absence_witnesses'],'VISIBLE_PROVIDER_CANDIDATES_OVERRIDE_PROOF')
    p.rows[N1].pop(date(2020,11,30))
    by,receipt=compute(p)
    check(by[RD,N1]['value_status']=='SOURCE_NULL' and by[RD,N1]['reason']==CARRIER_NULL,
          'PRODUCER_TARGET_USES_EXISTING_SOURCE_NULL_BRANCH')
    check(any(x['native']==N1 and x['role']=='CARRIER' for x in receipt['absence_witnesses']),
          'PRODUCER_TARGET_WITNESS_PROVENANCE')
    p=fixture(pilot,facade)
    p.rows[N2].pop(date(2020,11,30))
    pair,receipt=compute(p)
    check(any(x['native']==N2 and x['role']=='RD_COHORT' for x in receipt['absence_witnesses'])
          and pair[RD,N1]['value_status']=='FINITE','COHORT_EXCLUDES_ONLY_WITNESSED_ABSENCE')
    p=fixture(pilot,facade)
    p.rows[N3].pop(date(2020,11,30))
    by,_=compute(p)
    check(by[RD,N1]['reason']==COHORT_UNPROVED and by[RD,N1]['raw_value'] is None,'UNPROVED_CURRENT_PEER_HOLDS_STRICT_COHORT')
    p=fixture(pilot,facade)
    original=p.report
    def fail_usd(key,sid,rp,field):
        cell=original(key,sid,rp,field)
        if key==TARGET and sid==N1 and field=='revenueusd':
            return dict(cell,state='HELD_UNKNOWN',reason='DEPENDENT_NONRELIANCE_SCOPE_REVIEW',value=None,selection_clock=None)
        return cell
    p.report=fail_usd
    by,receipt=compute(p)
    check(by[RD,N1]['value_status']=='HELD' and by[RD,N1]['reason']=='HELD_REQUIRED_GAMMA_NOT_CERTIFIED'
          and by[RD,N3]['reason']=='NOT_TOP_ANNUAL_COHORT_TERCILE'
          and receipt['engine']['202105:'+RD][TARGET]['cohort_state'] is None,
          ('USD_UNKNOWN_HOLDS_ONLY_TOP_GAMMA',by[RD,N1]['value_status'],by[RD,N1]['reason'],
           by[RD,N3]['reason'],receipt['engine']['202105:'+RD][TARGET]))
    p=fixture(pilot,facade)
    original=p.report
    def fail_rnd(key,sid,rp,field):
        cell=original(key,sid,rp,field)
        if key==TARGET and sid==N2 and field=='rnd':
            return dict(cell,state='HELD_UNKNOWN',reason='DEPENDENT_NONRELIANCE_SCOPE_REVIEW',value=None)
        return cell
    p.report=fail_rnd
    by,_=compute(p)
    check(by[RD,N1]['reason']=='HELD_UNKNOWN_RD_QUANTILE_POOL','CURRENT_NATIVE_NOTICE_HOLDS_WHOLE_POOL')


def test_reference():
    book=ProofBook([proof(N1,TARGET,'CARRIER'),proof(N2,TARGET,'RD_COHORT')],SNAP,'ARTIFICIAL')
    p=SimpleNamespace(cuts={TARGET:CUT},members={TARGET:[N1,N2]},carrier=lambda key,sid:(None,'HELD_UNPROVED_ARY_HISTORY'),
                      supports=lambda key,sid:([],None))
    independent=independent_reference(p,book,snapshot=SNAP,origin='ARTIFICIAL')
    check(independent.carrier(TARGET,N1)==(None,CARRIER_NULL) and
          independent.carrier(TARGET,N2)==(None,'HELD_UNPROVED_ARY_HISTORY'),'INDEPENDENT_CARRIER_ROLE_SEPARATE')
    check(independent.current_set(TARGET)==({},COHORT_UNPROVED),'INDEPENDENT_UNPROVED_COHORT_MEMBER_NOT_DROPPED')
    p.members[TARGET]=[N2]
    check(independent.current_set(TARGET)==({},None),'INDEPENDENT_PROVED_CURRENT_ABSENCE_EXCLUSION')
    p.members[TARGET]=[N1]
    p.carrier=lambda key,sid:('2020-11-30',None)
    p.row=lambda *args:dict(cells={f:dict(state='VALID',value=Decimal(1)) for f in ('revenue','rnd')})
    p.math=SimpleNamespace(structure=lambda row:'VALID_CARRIER')
    scope=dict(target_node=TARGET,period='202105',clock='2021-06-01T21:00:01+00:00')
    mismatch=independent.output(scope,N1,RD,{}, {TARGET:({N1:('2020-11-29',2,None)},None)})
    check(mismatch['reason']=='COHORT_REPORT_CARRIER_MISMATCH' and mismatch['value_status']=='HELD',
          'INDEPENDENT_FROZEN_COHORT_REPORT_MISMATCH_HELD')
    check(book.find(N1,TARGET,'CARRIER','2021-06-01T21:00:01+00:00') is None,'WRONG_ASOF_NO_PROOF')
    check(book.find(N1,TARGET,'RD_COHORT',CUT) is None,'WRONG_ROLE_NO_PROOF')
    try:
        independent_reference(p,book,snapshot='OTHER',origin='ARTIFICIAL')
    except ValueError as err:
        check(str(err)=='ORACLE_WITNESS_SCOPE_MISMATCH','WRONG_SNAPSHOT_REJECTED')
    else:
        raise AssertionError('WRONG_SNAPSHOT_REJECTED')


def test_frozen_status():
    book=accepted_book()
    node='HISTORY:201001'
    at='2010-02-01T21:00:00+00:00'
    check(book.snapshot==SNAPSHOT and book.origin=='REAL','ROOT_ACCEPTED_REAL_WITNESS_BOOK')
    check(all(book.find(f'SHARADAR:{n}',node,'CARRIER',at) for n in (116023,190908)),
          'TWO_FROZEN_REAL_TARGET_COVERAGE_WITNESSES')
    check(book.find('SHARADAR:116023',node,'CARRIER','2010-02-01T21:00:01+00:00') is None,
          'NO_SCORE_CLOCK_SUBSTITUTION')


if __name__=='__main__':
    test_producer()
    test_reference()
    test_frozen_status()
    print(json.dumps({'pid':__import__('os').getpid(),'checks':CHECKS,'count':len(CHECKS),'real_factor_runs':0,'paid_source_reads':0,'effects':False}))
