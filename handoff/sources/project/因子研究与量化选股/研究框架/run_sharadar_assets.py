"""Full same-native-class annual factor computation, no predictive evaluation."""
from pathlib import Path
import argparse,json
import pandas as pd
from sharadar_batch import ROOT,read_bound_source,native_score,digest
from sharadar_assets import build_asset_batch_vectorized


def run(score_run,output):
    output=Path(output);score_run=Path(score_run)
    if not output.resolve().is_relative_to(ROOT):raise ValueError('framework output only')
    interface,binding=read_bound_source();paths=interface['datasets'];output.mkdir(parents=True,exist_ok=False)
    base=pd.read_parquet(score_run/'Mom12m_quality.parquet',columns=['security_id','permaticker','score_month','eligible','eligibility_reason','signal_available_at','venue_evidence_basis','venue_has_paired_history_events'])
    clocks={int(k):pd.Timestamp(v) for k,v in base.groupby('score_month').signal_available_at.first().items()}
    annual=pd.read_parquet(paths['annual_assets']);notices=pd.read_csv(paths['financial_reliability_notices'],keep_default_na=False)
    overlay=json.loads(Path(paths['KHC_asset_version_overlay']).read_text())
    sessions=pd.read_csv(interface['calendar']['path']).rename(columns={'close':'close_at'})
    sessions.session_date=pd.to_datetime(sessions.session_date).dt.strftime('%Y-%m-%d')
    result=build_asset_batch_vectorized(base.drop(columns='signal_available_at'),annual,sessions,clocks,notices,overlay)
    ranked=native_score(result.loc[result.eligible],'AssetGrowth',-1)
    quality=result.merge(ranked[['security_id','score_month','oriented_value','score']],on=['security_id','score_month'],how='left',validate='one_to_one')
    quality.to_parquet(output/'AssetGrowth_quality.parquet',index=False)
    scores=quality.loc[quality.score.notna(),['security_id','score_month','factor_id','score','signal_available_at']].rename(columns={'score_month':'period_id'});scores.period_id=scores.period_id.astype(str)
    scores.to_csv(output/'scores.csv',index=False)
    counts=quality.groupby(['score_month','eligible','factor_input_reason']).size().rename('rows').reset_index();counts.to_csv(output/'coverage_reasons.csv',index=False)
    meta={'scope':'full_period_same_native_class_ARY_computation_not_prediction','source':binding,'source_denominator':len(quality),'eligible':int(quality.eligible.sum()),'scores':len(scores),
        'issuer_bridge':'not applied; no direct ARY preserved as pending bridge','currency':'snapshot consistency only, historical invariance unproven',
        'formal_evaluation':False,'files':{p.name:digest(p) for p in output.iterdir() if p.is_file()},
        'code':{name:digest(ROOT/name) for name in ['sharadar_assets.py','sharadar_adapter.py','run_sharadar_assets.py']}}
    (output/'manifest.json').write_text(json.dumps(meta,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:meta[k] for k in ['source_denominator','eligible','scores','formal_evaluation']}))


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--score-run',required=True);p.add_argument('--output',required=True);a=p.parse_args();run(a.score_run,a.output)
