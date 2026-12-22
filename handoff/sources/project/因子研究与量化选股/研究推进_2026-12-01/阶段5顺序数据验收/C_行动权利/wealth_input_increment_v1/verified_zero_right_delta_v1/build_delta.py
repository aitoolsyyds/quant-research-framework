"""18local control plans,2verified canceled-common inputs; old outputs read only."""
from pathlib import Path
from hashlib import sha256
from datetime import datetime,timezone
import sys,json,re
import pandas as pd
from bs4 import BeautifulSoup
HERE=Path(__file__).resolve().parent
PARENT=HERE.parent
sys.path.insert(0,str(PARENT))
from increment import REVIEW,SOURCE,PLAN_COLS,connect
from consumer import read_window_qa
from zero_right import assess
SID='SHARADAR:197799'

def bind(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}
def write(name,x):
    text=json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n';(HERE/name).write_text(text)


def main():
    right_path=REVIEW/'derived/BBBYQ_primary_cancellation_right.json'
    record=json.loads(right_path.read_text());source=Path(record['source_path'])
    assert bind(source)['sha256']==record['source_sha256'] and record['economic_event_date']=='2023-09-29'
    assert record['security_id']==SID and record['right_type']=='COMMON_STOCK_CANCELLATION_NO_CONSIDERATION'
    text=re.sub(r'\s+',' ',BeautifulSoup(source.read_text(),'html.parser').get_text(' ',strip=True))
    assert 'on Friday, September 29, 2023' in text
    assert 'related rights to receive or purchase shares of common stock' in text
    assert 'were cancelled on the Effective Date without consideration and have no value' in text
    assert 'No shares of the Company' in text and 'reserved for future issuance' in text
    starts=[text.index('The Confirmed Plan became effective'),text.index('As a result of the Confirmed Plan becoming effective')]
    excerpt='\n\n'.join(text[i:i+1100] for i in starts)
    (HERE/'primary_excerpt.txt').write_text(excerpt+'\n')
    proof={'proof_id':'BBBYQ-197799-SEC-20230929-CANCELLED-COMMON-v1','security_id':SID,
        'issuer_cik':record['issuer_cik'],'effective_date':'2023-09-29','effective_time_precision':'date only; same-day planned opening is not auto-cleared',
        'primary_common_and_related_equity_cancellation_verified':True,'consideration_for_cancelled_common':0,
        'related_share_purchase_receive_rights_cancelled':True,'future_share_issuance_reserved_for_old_equity':False,
        'source':bind(source),'source_url':record['source_url'],'prior_verified_record':bind(right_path),
        'scope':'The original common class and rights held solely through that equity stake; no separately owned debt/preferred/independent legal claim or received security is silently zeroed',
        'not_the_zero_date':['2023-05-02 Nasdaq last-trade','later FINRA removal or deregistration'],
        'unit_semantics':'zero value of this explicitly cancelled claim for any held quantity; not a paid cash receipt or observed0price',
        'ex_post_only':True,'no_known_at_feature_use':True}
    write('verified_zero_right_contract.json',proof)
    c=connect();plans=pd.read_sql_query('select '+','.join(PLAN_COLS)+" from plans where security_id=? and period_id between '202211' and '202304' order by period_id,horizon_id",c,params=[SID])
    assert len(plans)==18
    actions=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    a=actions.loc[actions.permaticker.eq(197799)].copy();a['source_record_ordinal']=a.index
    exceptions=json.loads((REVIEW/'derived/rights_dependent_use_exceptions.json').read_text())
    allowed={'bankruptcyliquidation','delisted','regulatorydelisting','voluntarydelisting','namechangefrom','namechangeto',
             'tickerchangefrom','tickerchangeto','exchangefrom','exchangeto','sicchangefrom','sicchangeto','listed','initiated','relation','acquisitionof','mergerfrom','split','adrratiosplit'}
    controls=[];delta=[]
    for plan in plans.to_dict('records'):
        start=plan['expected_entry_at'][:10];end=plan['expected_exit_at'][:10]
        rows=a.loc[a.date.ge(start)&a.date.le(end)]
        other=rows.loc[~rows.action.isin(allowed|{'dividend'})]
        cash=rows.loc[rows.action.eq('dividend') & rows.date.gt(start)]
        unresolved=not other.empty or any(r['security_id']==SID and start<=r['event_date']<=end for r in exceptions)
        entry=c.execute('select open,zero_volume from quotes where permaticker=? and date=?',(197799,start)).fetchone()
        exit_quote=c.execute('select open,zero_volume from quotes where permaticker=? and date=?',(197799,end)).fetchone()
        base=read_window_qa(plan['period_id']);base=base.loc[base.security_id.eq(SID)&base.horizon_id.eq(plan['horizon_id'])]
        assert len(base)==1;base=base.iloc[0].to_dict()
        state=assess(plan,proof,entry_quote_valid=entry is not None and entry[0]>0,
                     other_rights_unresolved=unresolved,retained_cash_components=len(cash)>0)
        z={**plan,**state,'entry_quote_present':entry is not None,'original_exit_quote_present':exit_quote is not None,
            'before_wealth_input_status':base['wealth_input_status'],'source_action_ordinals':rows.source_record_ordinal.astype(int).tolist(),
            'source_action_types':sorted(rows.action.unique()),'other_economic_right_rows':len(other),'held_dividend_rows':len(cash),
            'proof_id':proof['proof_id'],'no_missing_quote_zero_imputation':True,'no_formal_label_generated':True}
        controls.append(z)
        if state['verified_zero_right_input']:
            assert exit_quote is None and len(other)==0 and len(cash)==0 and not unresolved
            updated=dict(base)
            updated.update(wealth_input_status='verified_zero_right_input',blocking_reasons='',verified_zero_right_input=True,
                zero_right_value=0.0,zero_right_effective_date=proof['effective_date'],zero_right_proof_id=proof['proof_id'],
                original_valuation_at=plan['expected_exit_at'],zero_is_market_quote=False,no_formal_return_label_generated=True,
                prior_wealth_input_status=base['wealth_input_status'],zero_right_source_sha256=proof['source']['sha256'])
            delta.append(updated)
    assert len(delta)==2
    pd.DataFrame(controls).to_parquet(HERE/'bounded_18_plan_checks.parquet',index=False)
    d=pd.DataFrame(delta)
    for col in ['entry_zero_volume','exit_zero_volume']:d[col]=d[col].astype('boolean')
    d.to_parquet(HERE/'window_delta.parquet',index=False);pd.testing.assert_frame_equal(pd.read_parquet(HERE/'window_delta.parquet'),d)
    otc=[r for r in controls if not r['original_exit_quote_present'] and r['expected_exit_at'][:10]<'2023-09-29']
    assert len(otc)==8 and all(not r['verified_zero_right_input'] for r in otc)
    write('validation.json',{'status':'PASS_BOUNDED_VERIFIED_ZERO_RIGHT_DATA_INPUT_ONLY_WAIT_CONTROLLER',
        'bounded_plans':18,'verified_zero_inputs':2,'pre_cancellation_OTC_missing_kept_unknown':8,'other_before_cancellation_quoted_controls':8,
        'changed_keys':d[PLAN_COLS].to_dict('records'),'before_status_counts':d.prior_wealth_input_status.value_counts().to_dict(),
        'after_status':'verified_zero_right_input','full_denominator_delta':0,'original_dates_and_native_security_unchanged':True,
        'additional_common_holder_rights_observed_in_two_windows':0,'held_cash_dividend_components_in_two_windows':0,
        'zero_date':'2023-09-29 actual plan effective; not Nasdaq exit or later FINRA removal',
        'source_bindings':[bind(right_path),bind(source),bind(SOURCE/'actions_native_inputs_units_v2.parquet'),bind(PARENT/'post_event_units_v2/manifest.json')],
        'command':str(Path(sys.executable).resolve())+' -B '+str(Path(__file__).resolve()),
        'no_full_plan_rerun':True,'no_labels_scores_or_effects':True,'created_at_utc':datetime.now(timezone.utc).isoformat()})
    c.close();print('PASS2 verified zero-right inputs;8pre-cancellation OTC gaps remain unknown;18local controls')
if __name__=='__main__':main()
