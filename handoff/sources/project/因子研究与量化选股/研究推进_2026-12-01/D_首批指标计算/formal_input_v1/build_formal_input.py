"""Project accepted score CSVs once into strict formal inputs; no feature/outcome computation."""
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import hashlib
import io
import json
import platform
import numpy as np
import pandas as pd
import pyarrow
import pyarrow.parquet as pq

OUT=Path(__file__).resolve().parent
D=OUT.parent
P=D.parents[1]
PROJECT=P.parent
ENTRY=P/'研究数据/Sharadar研究适用性审查_2026-12-01/review_batch_v2_1/batch_interface_v2_1.json'
COLUMNS=['period_id','security_id','factor_id','score','signal_available_at']
COUNTS={'Mom12m':455904,'AssetGrowth':409504}


def sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def binding(path):
    data=path.read_bytes()
    return {'path':str(path),'bytes':len(data),'sha256':sha_bytes(data)}


def require(ok, message):
    if not bool(ok):
        raise ValueError(message)


def main():
    original_manifest_bytes=(D/'manifest.json').read_bytes()
    original=json.loads(original_manifest_bytes)
    require(original['status']=='PASS','D not accepted locally')
    accepted=P/'中控/新中控接手_2026-12-01/D_首批计算中控验收.json'
    require(json.loads(accepted.read_text())['decision']=='PASS_FIRST_PAIR_FEATURE_NUMERIC_AND_INTERFACE_SCOPE','controller acceptance missing')
    entry=json.loads(ENTRY.read_text())
    require(entry['version']=='sharadar-purpose-batch-v2.1-metadata-correction','wrong canonical entry')
    schedule_path=Path(entry['datasets']['schedule'])
    source_schedule_bytes=schedule_path.read_bytes()
    schedule_in=pd.read_csv(io.BytesIO(source_schedule_bytes),dtype={'score_month':str})
    periods=pd.period_range('2010-01','2025-12',freq='M').strftime('%Y%m').tolist()
    require(schedule_in.score_month.tolist()==periods,'schedule must contain canonical 192 ordered months')
    require(not schedule_in.score_month.duplicated().any(),'duplicate month schedule')
    clocks=(pd.to_datetime(schedule_in.last_month_session_close_utc,utc=True)+pd.Timedelta(seconds=1))
    require((clocks<pd.to_datetime(schedule_in.first_following_session_open_utc,utc=True)).all(),'score not before following open')
    clock_map=dict(zip(periods,clocks.map(lambda t:t.isoformat())))
    schedule=pd.DataFrame([{'period_id':p,'factor_id':f,'signal_available_at':clock_map[p]} for p in periods for f in COUNTS])
    require(len(schedule)==384 and not schedule.duplicated(['period_id','factor_id']).any(),'schedule completeness')
    source_records=[]
    frames=[]
    for factor,folder in [('Mom12m','full192_v21'),('AssetGrowth','assets_full192_v21')]:
        path=P/'研究框架/sharadar_batch_runs'/folder/'scores.csv'
        old_manifest_path=path.parent/'manifest.json'
        old=json.loads(old_manifest_path.read_text())
        data=path.read_bytes()  # one disk read per score source, hash and parse same bytes
        source_hash=sha_bytes(data)
        require(source_hash==old['files']['scores.csv'],'accepted source score hash mismatch')
        require(old['source']['interface_sha256']==sha_bytes(ENTRY.read_bytes()),'source canonical entry mismatch')
        frame=pd.read_csv(io.BytesIO(data),dtype={'period_id':str,'security_id':str,'factor_id':str,'signal_available_at':str},float_precision='round_trip')
        require(set(frame)==set(COLUMNS),'unexpected or missing source fields')
        frame=frame[COLUMNS]
        require(len(frame)==COUNTS[factor] and frame.factor_id.eq(factor).all(),'source factor/count mismatch')
        require(frame.period_id.str.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])').all() and frame.period_id.isin(periods).all(),'noncanonical month')
        require(set(frame.period_id)==set(periods),'missing scored month')
        require(frame.security_id.str.fullmatch(r'SHARADAR:[1-9][0-9]*').all(),'noncanonical native key')
        require(not frame.duplicated(['period_id','security_id','factor_id']).any(),'duplicate score key')
        require(np.isfinite(frame.score).all() and frame.score.gt(0).all() and frame.score.le(1).all(),'invalid percentile score')
        require(frame.signal_available_at.eq(frame.period_id.map(clock_map)).all(),'source clock differs from canonical schedule')
        source_records.append({'factor_id':factor,'path':str(path),'bytes':len(data),'sha256':source_hash,
            'recorded_accepted_sha256':old['files']['scores.csv'],'rows':len(frame),'read_count':1,
            'producer_manifest':binding(old_manifest_path),'projection':COLUMNS,
            'score_handling':'verbatim parsed round-trip float64; no calculation, rescaling, filtering or label join'})
        frames.append(frame)
    combined=pd.concat(frames,ignore_index=True)
    require(len(combined)==865408,'combined score count')
    require(not combined.duplicated(['period_id','security_id','factor_id']).any(),'combined duplicate')
    require(combined.groupby('period_id').signal_available_at.nunique().eq(1).all(),'cross-factor clock conflict')
    require(combined.groupby(['period_id','factor_id']).ngroups==384,'combined factor-month coverage')
    combined.to_parquet(OUT/'combined_scores.parquet',index=False)
    (OUT/'schedule.json').write_text(json.dumps(schedule.to_dict('records'),ensure_ascii=False,indent=2)+'\n')
    reread=pd.read_parquet(OUT/'combined_scores.parquet')
    pd.testing.assert_frame_equal(reread,combined,check_exact=True)
    schedule_reread=pd.DataFrame(json.loads((OUT/'schedule.json').read_text()))
    pd.testing.assert_frame_equal(schedule_reread,schedule,check_exact=True)
    for factor,source in zip(COUNTS,frames):
        actual=reread.loc[reread.factor_id.eq(factor)].reset_index(drop=True)
        pd.testing.assert_frame_equal(actual,source.reset_index(drop=True),check_exact=True)
    footer=pq.ParquetFile(OUT/'combined_scores.parquet')
    require(footer.schema.names==COLUMNS and footer.metadata.num_rows==865408,'strict parquet schema/footer')
    require((D/'manifest.json').read_bytes()==original_manifest_bytes,'accepted D manifest changed')
    parent_matches={name:sha_bytes((D/name).read_bytes())==v['sha256'] for name,v in original['files'].items()}
    require(all(parent_matches.values()),'accepted D artifact changed')
    counts=combined.groupby(['period_id','factor_id']).size().rename('score_rows').reset_index()
    counts.to_csv(OUT/'score_counts.csv',index=False)
    manifest={
        'version':'D_formal_input_v1','status':'PASS_PENDING_CONTROLLER_BINDING',
        'scope':'formal score and schedule projection only; no outcome computation',
        'score_columns':COLUMNS,'score_rows':len(combined),'factor_counts':COUNTS,
        'score_months':192,'factor_month_schedule_rows':len(schedule),'first_period':periods[0],'last_period':periods[-1],
        'source_scores':source_records,
        'canonical_entry':binding(ENTRY),
        'canonical_schedule':{'path':str(schedule_path),'bytes':len(source_schedule_bytes),'sha256':sha_bytes(source_schedule_bytes)},
        'clock_rule':'actual last exchange session close UTC +1 second; each source clock checked equal and preserved',
        'universe_denominator':{'canonical_path':entry['datasets']['eligibility'],'source_keys':4041984,'eligible_keys':489882,
            'treatment':'independent canonical v2 qualification, not copied or joined; missing feature scores not fabricated'},
        'D_numeric_manifest':binding(D/'manifest.json'),'D_controller_acceptance':binding(accepted),
        'checks':{'exact_source_rows_and_scores':True,'strict_columns':True,'finite_percentiles':True,
            'unique_score_keys':True,'complete_384_factor_months':True,'canonical_shared_clock':True,
            'parquet_readback_exact':True,'schedule_readback_exact':True,'all_valid_scores_preserved':True,
            'accepted_D_files_unchanged':all(parent_matches.values())},
        'not_run':['factor recomputation','quality panel reads','source daily reads','label filtering','labels','IC','group returns','backtest'],
        'python':sys.version,'executable':sys.executable,'pandas':pd.__version__,'pyarrow':pyarrow.__version__,'platform':platform.platform(),
        'command':f'.venv-qlib/bin/python -B "{OUT}/build_formal_input.py"',
        'parquet_footer':{'rows':footer.metadata.num_rows,'row_groups':footer.metadata.num_row_groups,'schema':str(footer.schema_arrow)},
        'outputs':{f.name:binding(f) for f in OUT.iterdir() if f.is_file() and f.name!='source_manifest.json'}
    }
    (OUT/'source_manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:manifest[k] for k in ['status','score_rows','factor_counts','factor_month_schedule_rows','checks']},ensure_ascii=False))

if __name__=='__main__':
    main()
