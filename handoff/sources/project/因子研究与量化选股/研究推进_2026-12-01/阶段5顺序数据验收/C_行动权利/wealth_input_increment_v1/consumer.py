"""Stage5 ex-post fixed-horizon DATA interface. Not features, signals or labels."""
from pathlib import Path
from datetime import date
import re,json
import pandas as pd
ROOT=Path(__file__).resolve().parent
CURRENT=ROOT/'post_event_units_v2'
KEY=['period_id','security_id','horizon_id']


def _period(period):
    if not isinstance(period,str) or not re.fullmatch('[0-9]{6}',period):raise ValueError('canonical YYYYMM required')
    date(int(period[:4]),int(period[4:]),1)
    return period


def read_window_qa(period,*,purpose='ex_post_fixed_horizon_data_qa'):
    if purpose!='ex_post_fixed_horizon_data_qa':raise ValueError('future unit/mark QA is not historical feature known_at input')
    period=_period(period)
    progress=json.loads((CURRENT/'progress.json').read_text())
    if progress['status']!='COMPLETE_FULL_PLAN_DATA_QA_NOT_LABELS' or period not in progress['months']:raise ValueError('period not in completed original plan scope')
    frame=pd.read_parquet(CURRENT/'months'/period/'window_qa.parquet')
    delta=pd.read_parquet(CURRENT/'B_overlay_delta/window_delta.parquet')
    delta=delta.loc[delta.period_id.eq(period)]
    frame['price_source_view']='frozen_native_SQLite_boundary_quote'
    if len(delta):
        keys=set(map(tuple,delta[KEY].itertuples(index=False,name=None)))
        assert len(keys)==len(delta)
        existing=set(map(tuple,frame[KEY].itertuples(index=False,name=None)))
        assert keys<=existing
        keep=~pd.MultiIndex.from_frame(frame[KEY]).isin(pd.MultiIndex.from_frame(delta[KEY]))
        replacement=delta.drop(columns=[c for c in delta.columns if c not in frame.columns]).copy()
        replacement['price_source_view']='accepted_B_ordinary_overlay_exact_observation'
        frame=pd.concat([frame.loc[keep],replacement[frame.columns]],ignore_index=True)
    assert not frame.duplicated(KEY).any() and len(frame)==progress['months'][period]['plan_rows']
    frame=frame.sort_values(['security_id','horizon_id']).reset_index(drop=True)
    frame.attrs.update(interface='wealth-input-increment-v1',ex_post_only=True,formal_labels=False,features_allowed=False)
    return frame


def read_components(*,purpose='ex_post_fixed_horizon_data_qa'):
    if purpose!='ex_post_fixed_horizon_data_qa':raise ValueError('not historical known_at features')
    return pd.read_parquet(CURRENT/'components_enriched.parquet')
