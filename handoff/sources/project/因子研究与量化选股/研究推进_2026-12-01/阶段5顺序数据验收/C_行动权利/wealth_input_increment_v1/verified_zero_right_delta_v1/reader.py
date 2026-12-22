"""Opt-in bounded zero-right overlay; parent complete-plan QA stays immutable."""
from pathlib import Path
import importlib.util,json
from hashlib import sha256
import pandas as pd
HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('C5_immutable_parent_qa_reader',HERE.parent/'consumer.py')
base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)


def read_window_qa(period,*,purpose='ex_post_fixed_horizon_data_qa'):
    if purpose!='ex_post_fixed_horizon_data_qa':raise ValueError('verified cancellation is ex-post data, not historical known_at features')
    frame=base.read_window_qa(period,purpose=purpose)
    validation=json.loads((HERE/'validation.json').read_text())
    for ref in validation['source_bindings']:
        if ref['path'].endswith('post_event_units_v2/manifest.json'):
            assert sha256(Path(ref['path']).read_bytes()).hexdigest()==ref['sha256']
    frame['verified_zero_right_input']=False
    frame['zero_right_value']=pd.Series(pd.array([pd.NA]*len(frame),dtype='Float64'))
    frame['zero_right_effective_date']=None;frame['zero_right_proof_id']=None
    frame['zero_is_market_quote']=pd.Series(pd.array([pd.NA]*len(frame),dtype='boolean'))
    frame['zero_right_source_sha256']=None
    delta=pd.read_parquet(HERE/'window_delta.parquet');delta=delta.loc[delta.period_id.eq(period)]
    for r in delta.to_dict('records'):
        mask=frame.security_id.eq(r['security_id']) & frame.horizon_id.eq(r['horizon_id'])
        assert int(mask.sum())==1
        old=frame.loc[mask].iloc[0]
        for key in ['period_id','security_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at']:assert old[key]==r[key]
        assert old['wealth_input_status']==r['prior_wealth_input_status']
        for key in ['wealth_input_status','blocking_reasons','verified_zero_right_input','zero_right_value','zero_right_effective_date','zero_right_proof_id','zero_is_market_quote','zero_right_source_sha256']:
            frame.loc[mask,key]=r[key]
        # An observed exit quotation is still absent. This is a different source
        # of economic value, not a synthetic0 price or a canceled-stock sale.
        assert not frame.loc[mask,'exit_native_quote_valid'].any()
    frame.attrs.update(verified_zero_overlay='BBBYQ-native197799-v1',formal_labels=False,ex_post_only=True)
    return frame
