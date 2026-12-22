"""Audit time overlap and eligibility metadata only. Do not read any return column or price."""
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,F,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,bind,save
from sample_contact_v40 import OUT as C
from types import SimpleNamespace
CODE=Path(__file__).resolve()
OUT=X/('短线历史接触边界-'+sha(CODE)[:12])
NOTE='仅核对元数据与资格检查。ROC、排名及端点缺口已被处理，不足以确认是否曾看收益。没有独立样本放行。'
def run(db,td):
    pins={}
    def metadata(path):
        names=db.read_parquet(str(path)).columns
        size=db.execute('select num_rows from parquet_file_metadata(?)',[str(path)]).fetchall()[0][0]
        return SimpleNamespace(num_rows=size,schema=SimpleNamespace(names=names))
    def pin(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return p
    bind(pins,C,'74e21463add688b0ac9dc0ca2c0be3133439a999ee317769f0de40d9158b525d','五榜独立性资格.csv')
    fr=read(pin(F/'开封前核对.json','bc79c180f1a8754b5ec633d554917befda5795db7e2a8788b67a449004cdd2ed'))['pins']
    K=M.parents[1]/'因子历史库'
    G=K/'指标/TALIB%3A%3AROC/研究试算/模型时钟-v1'
    Z=K/'研究与榜单/V3.2历史诊断/51c484295f7d9f7b'
    key='cdf80d4e185c17aa1a66e28488752a6a5dcc7b9f7a00b7cae187b2d81458d0cc'
    cfg=read(pin(G/'输入.json',key))
    a=read(pin(G/'全期原始行情核对.json','80f37032574111f04cc22bc559bead7b6494ca0ba836eaeb2a8d8987862e889c'))
    check(cfg['mode']=='MODELED_ONLY' and not a['strict_known_at_proven'],'ROC')
    for n,h in [('roc_history',cfg['code']),('verify_roc_history',a['verifier']),('price_grid',cfg['grid'])]:
        pin(G/'程序版本'/(n+'.py'),h)
    files=read(pin(G/'汇总.json',a['summary_sha256']))['months']
    cols='security_id observation_date source_id component formula_version cutoff_utc qualification_asof_model strict_known_at_proven lag_day lag_source_row_id current_source_row_id lag_close current_close modeled_roc_pct numerical_status release_state'.split()
    logs=[]
    for m in files:
        dt=m['batch'][:7]
        if not '2021-01'<=dt<='2023-12': continue
        h=G/(dt+'.json')
        check(m==read(h) and m['binding']==key and not m['strict_known_at_proven'],dt)
        pins[str(h)]=sha(h)
        p=pin(G/(dt+'.parquet'),m['sha256'])
        meta=metadata(p)
        check(str(p)==m['path'] and meta.schema.names==cols and meta.num_rows==sum(m['counts'].values()),dt)
        logs.append(dict(month=dt,rows=meta.num_rows,price_columns='lag_close,current_close',signal='modeled_roc_pct',future_return_columns=0))
    check(len(logs)==len({x['month'] for x in logs})==36,'ROC monthly')
    save(td/'旧试算结构.csv',logs)
    before=read(pin(M/'V3.1研究输入/c52342240b2e2576/ROC两源同池敏感性.json','d39f5a2ca9dc0e448246b9ee08ba98f1e3ae57efe0a353bbef4310de5c5583d5'))
    check(not before['returns_read'] and before['formal']==False,'prior price')
    rp=Z/'资格合并重排-495bc0f948be'
    def frozen(p):return pin(p,fr[str(p)])
    allrec=read(frozen(rp/'全期核对.json'))
    check(not allrec['returns_read'] and not allrec['labels_released'],'ranks')
    yearset=[]
    for y in ['2021','2022','2023']:
        p=Z/y/'核对.json'
        rec=read(pin(p,allrec['pins'][str(p)]))
        check(not rec['returns_read'] and not rec['formal'],'research panel')
        files=[Z/y/'每日诊断.parquet',rp/(y+'每日.parquet')]
        raw,rev=[metadata(frozen(v)) for v in files]
        check(raw.num_rows==rev.num_rows==rec['stats'][-1][2] and rev.schema.names==
          'd sid ticker_hint reason up_rank up_pct up_count down_rank down_pct down_count'.split(),'rank archive')
        check(set(raw.schema.names)==set('d sid cutoff freq ticker_hint identity_hint asof_day venue_grade venue_issue class_block class_alert risk_alert a_state a_change a_risk a_zero b_change b_risk b_zero pool_gap price_hold diagnostic_grade roc_version lag_day x y roc_raw seed_date risk_version held_natr natr_state roc_gap risk_status up2 down2 up_pos down_pos pool_n paired_n up_score down_score'.split()),'diagnostic')
        yearset.append(dict(year=y,days=rec['stats'][-1][1],rows=raw.num_rows,days_revised=allrec['stats'][y][-1][2],receipt_returns_read=rec['returns_read']))
    check(sum(r['days'] for r in yearset)==753 and all(r['days']==r['days_revised'] for r in yearset),'days')
    save(td/'历史排行覆盖.csv',yearset)
    z=F.parent/'端点合并-0c63ea84b5ac/五法逐窗-228dcb425f04'
    independent=read(pin(z/'独验-61ae38a09baf.json','a11d331d8b0354ec08fcb805d7371c1efab42fad7eabb4c6f6ff1a7bc6dcf675'))
    original=read(pin(z/'验算.json',independent['pins'][str(z/'验算.json')]))
    check(all(not x['returns_read'] and not x['labels_released'] for x in [independent,original]),'label release')
    f='逐期资格检查.parquet'
    path=pin(z/f,original['files'][f])
    q=db.execute
    q("""create temp table records as select branch,signal_day,reason,seats,front_ok,base_ok,
           top_large_diff>0 flag,top_has_end_event>0 has_event from read_parquet(?)
           where freq='short' and horizon=1 and cohort='comparison'""",[str(path)])
    check(q("""select count(*),count(distinct (signal_day,branch)),countif(reason='CROSS_BOUNDARY'),
      countif(seats<>20 or year(signal_day::date) not between 2021 and 2023) from records""").fetchone()==(1506,1506,6,0),'keys')
    findings=[]
    for b,n,bad,pool,flag,ev,anyflag in q("""select branch,count(*),countif(not front_ok),countif(not base_ok),
           countif(flag),countif(has_event),countif(not front_ok or flag or has_event)
           from records where reason='IN_PERIOD' group by branch order by branch""").fetchall():
        findings.append(dict(branch=b,days=n,base_top_gap=bad,base_pool_gap=pool,large_difference=flag,end_event=ev,any_top_warning=anyflag))
    check([(v['branch'],v['days'],v['base_top_gap'],v['base_pool_gap']) for v in findings]==[('down',750,31,742),('up',750,15,742)],'prior metadata')
    save(td/'旧端点检查范围.csv',findings)
    engine=M.parents[1]/'因子研究与量化选股/研究框架/runner_runs/20261201_v4_fixed_wait'
    run=read(pin(engine/'run_status.json','b68a078246d6c80ec6f045afc1d841cc7f9bfe36df5fc0b896a4fcdd8a1ac44b'))
    plan=read(pin(engine/'registered_plan.json','3f29390bda2a3e0881486a75ff59d30a702f05c970b2401e6bf28b68bc22cd19'))
    check(not run['analysis_executed'] and run['status']=='WAIT_DATA' and
        {x.split(':')[0] for x in plan['primary_test_ids']}=={'Mom12m','AssetGrowth'},'legacy runner')
    write(td/'短线后续验证条件.json',dict(scope='2021–2023',allowed_to_open=False,independent=None,
        prior_trial='具体核查的旧运行未执行分析，主检验仅有资产增长和月度动量，不能据此推断所有其他试验。',price_endpoint_checked=True,
        missing=['能覆盖其他脚本、人工查阅、旧试验和外部副本的接触证据','证明规则未用比较期结果调过','独立样本及使用授权','按用途补齐时点、权益和开盘成交证据'],
        action='若无法证明，保持仅供描述。按原预注册从封存与独立性证据齐备后连续积累504个完整交易日，期满一次复核。未启动。'))
    return pins,dict(months=len(logs),modeled=sum(r['rows'] for r in logs),days=753,rank_rows=sum(r['rows'] for r in yearset),
        checks=findings,independence='not_established',outcomes_used=False,release=False)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

