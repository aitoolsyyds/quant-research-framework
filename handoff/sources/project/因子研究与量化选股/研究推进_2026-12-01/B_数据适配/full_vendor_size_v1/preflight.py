import hashlib,json,shutil
from pathlib import Path
import numpy as np,pandas as pd,pyarrow.parquet as pq
OUT=Path(__file__).resolve().parent;ROOT=OUT.parents[3]
DATA=ROOT/'因子研究与量化选股/研究数据';REVIEW=DATA/'Sharadar研究适用性审查_2026-12-01'
SOURCE=DATA/'Sharadar全历史_2026-12-01/clean/daily.parquet'
CANON=REVIEW/'review_batch_v2_1/batch_interface_v2_1.json'
AKEYS=ROOT/'因子研究与量化选股/研究推进_2026-12-01/A_指标数据映射/next_batch_full_features_v1/eligible_keys.parquet'
MASTER=REVIEW/'derived/security_master_native.csv'

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(p,d):
    temp=p.with_suffix('.tmp');temp.write_text(json.dumps(d,ensure_ascii=False,indent=2,default=str)+'\n');temp.replace(p)

def run():
    policy=json.loads((OUT/'policy.json').read_text());canonical=json.loads(CANON.read_text())
    keys=pd.read_parquet(AKEYS)
    assert len(keys)==489882 and keys.permaticker.nunique()==6077 and keys.score_month.nunique()==192
    assert not keys.duplicated(['security_id','score_month']).any()
    assert keys.security_id.eq('SHARADAR:'+keys.permaticker.astype(str)).all()
    # Small compressed canonical qualification projection verifies every reused key,not new venue inference.
    actual=pq.read_table(canonical['datasets']['eligibility'],filters=[('eligible','=',True)],columns=['score_month','permaticker','security_id']).to_pandas()
    cols=['score_month','permaticker','security_id']
    pd.testing.assert_frame_equal(keys[cols].sort_values(cols).reset_index(drop=True),actual.sort_values(cols).reset_index(drop=True),check_dtype=False)
    cal=pd.read_csv(canonical['calendar']['path']).rename(columns={'close':'close_at'})
    cal.session_date=pd.to_datetime(cal.session_date);cal.close_at=pd.to_datetime(cal.close_at,utc=True)
    cal['month']=cal.session_date.dt.year*100+cal.session_date.dt.month
    months=np.array(sorted(keys.score_month.unique()));clocks=cal.groupby('month').close_at.max().reindex(months)
    assert pd.to_datetime(keys.eligibility_asof_utc,utc=True).eq(keys.score_month.map(clocks)).all()
    keys['score_at']=pd.to_datetime(keys.eligibility_asof_utc,utc=True)+pd.Timedelta(seconds=1)
    keys.to_parquet(OUT/'target_keys.parquet',index=False)
    master=pd.read_csv(MASTER,keep_default_na=False,dtype={'permaticker':'int64'})
    assert not master.ticker.duplicated().any() and not master.permaticker.duplicated().any()
    assert set(keys.permaticker).issubset(set(master.permaticker))
    f=pq.ParquetFile(SOURCE);assert all(c in f.schema_arrow.names for c in policy['source_projection'])
    free=shutil.disk_usage(OUT).free;assert free>5*1024**3
    report={'status':'PASS','canonical_keys':len(keys),'ever_native_ids':6077,'score_months':192,'canonical_full_key_equality':True,
      'source':{'path':str(SOURCE),'bytes':SOURCE.stat().st_size,'mtime_ns':SOURCE.stat().st_mtime_ns,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'schema':str(f.schema_arrow)},
      'canonical_entry':str(CANON),'canonical_eligibility':canonical['datasets']['eligibility'],'reused_target_input':str(AKEYS),'reused_target_sha256':sha(AKEYS),
      'target_keys_sha256':sha(OUT/'target_keys.parquet'),'master':str(MASTER),'master_sha256':sha(MASTER),'calendar':canonical['calendar']['path'],
      'calendar_sha256':sha(canonical['calendar']['path']),'policy_sha256':sha(OUT/'policy.json'),'disk_free_bytes':free,'conservative_output_ceiling_bytes':1024**3,
      'memory_estimate':'~1.17m dense interval cells,under600MiB plus one source batch;no full40m materialization',
      'algorithm':'one projected source stream;per6077native x192score-interval latest state;backward carry then restrict exact489882 targets',
      'no_new_big_source_hash':True,'existing_daily_QA':str(DATA/'Sharadar全历史_2026-12-01/clean/daily.audit.json')}
    put(OUT/'preflight.json',report);print(json.dumps({'status':'PASS','keys':489882,'ids':6077,'source_rows':f.metadata.num_rows,'disk_free_GiB':round(free/1024**3,1)}))
    return report
if __name__=='__main__':run()
