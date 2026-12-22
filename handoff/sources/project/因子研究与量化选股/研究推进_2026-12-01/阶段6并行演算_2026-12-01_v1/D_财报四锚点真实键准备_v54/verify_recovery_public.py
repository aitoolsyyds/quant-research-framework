"""Public local checks. Imports the recovery code without running its source projection."""
from datetime import date
import gzip
import json
import os
from pathlib import Path
from run_keys_v2 import identity, notice_candidates, calendar, PRIOR_SOURCE_BYTES, SOURCE_CAP, REFS

def main():
    targets=['SHARADAR:1','SHARADAR:2','SHARADAR:3']
    master=b'security_id,permaticker,ticker,relatedtickers,currency\nSHARADAR:1,1,CURRENT,OTHER OLD,USD\nSHARADAR:2,2,OTHER,RELATED,USD\n'
    routes,evidence=identity(master,targets)
    assert routes['SHARADAR:1']['tickers']==['CURRENT','OLD','OTHER']
    assert routes['SHARADAR:3']['scope']=='UNRESOLVED'
    assert evidence['SHARADAR:1']['ticker_candidate_paths'][2]['current_master_security_id_claims']==['SHARADAR:2']
    assert evidence['SHARADAR:1']['historical_alias_and_entity_bridge']=='UNVERIFIED'
    fixed=b'ticker_raw,ticker_canonical,permaticker,filing_date,eventcodes,notice_type,affected_periods,affected_concepts,use_rule\nOLD,OTHER,1,2021-01-04,42,notice,UNKNOWN,UNKNOWN,inspect\nMISS,MISS,,2021-02-04,42,notice,UNKNOWN,UNKNOWN,inspect\n'
    selected=notice_candidates(fixed,targets,{'OLD':['SHARADAR:1'],'OTHER':['SHARADAR:2']})
    r=selected['selected'][0]
    assert selected['input_notice_rows']==2 and len(selected['selected'])==1
    assert r['snapshot_notice_native_id']=='SHARADAR:1' and r['candidate_security_ids']==targets[:2]
    assert r['ticker_matches_by_source_field']=={'ticker_raw':['SHARADAR:1'],'ticker_canonical':['SHARADAR:2']}
    fake_calendar=gzip.compress(b'session_date,open,close\n2020-12-31,2020-12-31T14:30:00+00:00,2020-12-31T21:00:00+00:00\n2021-01-04,2021-01-04T14:30:00+00:00,2021-01-04T21:00:00+00:00\n')
    days,close=calendar(fake_calendar,[dict(last_session='2020-12-31',decision_date='2021-01-04',
                                                  primary_decision_at='2021-01-04T21:00:00+00:00')])
    assert days==[date(2020,12,31),date(2021,1,4)] and close[-1]=='2021-01-04T21:00:00+00:00'
    cum=PRIOR_SOURCE_BYTES+sum(REFS.values())+36_346_067
    assert cum==65_720_787 < SOURCE_CAP
    result=dict(status='PASS_ARTIFICIAL_REFERENCE_PARSER_AND_CUMULATIVE_BUDGET',pid=os.getpid(),
                checks=['candidate alias is not a bridge','missing master target is unresolved',
                        'cross-native related label remains ambiguous','actual notice header matched',
                        'notice native ID and both alias bases retained',
                        'unrelated notice dropped','strict next calendar close verified','cumulative budget'],
                source_opens=0,real_key_opens=0,projected_cumulative_source_bytes_if_released=cum)
    Path('public_recovery_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':
    main()
