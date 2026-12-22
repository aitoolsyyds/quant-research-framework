"""Verify release boundaries using calendar, receipt links and month keys only."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
from returns_v40 import M,F,R,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,save
CODE=Path(__file__).resolve()
OUT=X/('五榜样本接触核查-'+sha(CODE)[:12])
NOTE='仅核试点样本元数据、版本绑定和窗口日历。旧方案20交易日与现行月初到月初不等同。月份重合是旧研究接触证据，未打开后续逐股收益或调用旧评分。'
def run(db,td):
    pins={}
    def pin(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return p
    def fields(p,h,*allow):
        x=read(pin(p,h))
        return {k:x[k] for k in allow}
    old=M.parents[1]/'因子研究与量化选股/长线MVP月度候选'
    art=old/'产物'
    plan='a13b44c98304a33d59df2a2933ca9f1ae9861dcaab222fc3f5d7105e7e8bf684'
    conf=read(pin(old/'样本划分.json',plan))
    dev=fields(art/'development.json','806750505109a9b20b99abccaf909f378e5ccbd92b30833133e6a26d359cbe01','sample_plan_sha256','months','history_csv_sha256')
    pilot=fields(art/'pilot.json','9a36935534f15517126753aa9c944c237922ff5bf1a1dc3feb8de6224d5d1d9f','sample_plan_sha256','months')
    digest='a7133e5547e9b5c9d956f55ca82bf40d1c8bdb9b7e64c487dd2eff4b2d60f1fb'
    summary=fields(art/'development-汇总.json',digest,'common_months','source_panel_sha256','research_sha256','policy_sha256')
    lock=fields(art/'冻结规则.json','919323225da330f489713b0a50f9a227eabbd4535c06c7f03935d1518e175754',
        'sample_plan_sha256','research_sha256','history_sha256','development_summary_sha256','policy_sha256')
    check(dev['sample_plan_sha256']==pilot['sample_plan_sha256']==lock['sample_plan_sha256']==plan and
        dev['history_csv_sha256']==summary['source_panel_sha256'] and summary['research_sha256']==lock['research_sha256']
        and summary['policy_sha256']==lock['policy_sha256'] and lock['development_summary_sha256']==digest,'legacy binding')
    local=CODE.parents[2]/'因子研究与量化选股/长线MVP月度候选'
    for n in ('research','history'):pin(local/(n+'.py'),lock[n+'_sha256'])
    check(conf['observation_sessions']==20 and conf['development_start']=='2021-01' and conf['holdout_start']=='2025-01','old cohort')
    reg=read(pin(R/'预注册回执.json','305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9'))
    hyp=read(pin(R/'五榜验证规则.json',reg['files']['五榜验证规则.json']))
    fr=read(pin(F/'开封前核对.json','bc79c180f1a8754b5ec633d554917befda5795db7e2a8788b67a449004cdd2ed'))
    k=R.parent/'41dda365f091c489'
    calendar=read(pin(k/'八种期限观察日历.json',reg['pins'][str(k/'八种期限观察日历.json')]))
    p=pin(k/'观察起止时间.parquet','9c2f3cc8e038a0ffe2b78a2539ffae8a63b16396a5f50666cb8e6141591581e2')
    check(pins[str(p)] in str(calendar) and not reg['independence_verified'] and not fr['returns_read'],'metadata')
    z=F.parent/'端点合并-0c63ea84b5ac/五法逐窗-228dcb425f04'
    proof=read(pin(z/'独验-61ae38a09baf.json','a11d331d8b0354ec08fcb805d7371c1efab42fad7eabb4c6f6ff1a7bc6dcf675'))
    doc=read(pin(z/'验算.json',proof['pins'][str(z/'验算.json')]))
    summary_file=pin(z/'主期限比较.csv',proof['pins'][str(z/'主期限比较.csv')])
    check(not doc['returns_read'] and not proof['returns_read'] and not doc['authority_to_open'] and
        doc['files'][summary_file.name]==pins[str(summary_file)],'released')
    db.read_parquet(str(p)).create_view('cal')
    schedule=db.execute("""select freq,signal_day,reason,opened from cal where horizon=1 and cohort='comparison'
          order by freq,signal_day""").fetchall()
    months=[]
    for freq,d,reason,opened in schedule:
        check(2021<=d.year<=2023 and opened is False,'isolation')
        if freq!='long':continue
        m=d.strftime('%Y-%m')
        months.append(dict(month=m,in_period=int(reason=='IN_PERIOD'),legacy_panel=int(m in dev['months']),
            legacy_joint=int(m in summary['common_months']),pilot=int(m in pilot['months'])))
    check(len(months)==36 and sum(m['legacy_panel'] for m in months)==36 and
          [m['month'] for m in months if not m['legacy_joint']]==['2022-06'] and
          sum(m['in_period']*m['legacy_joint'] for m in months)==33,'overlap')
    save(td/'长线月份接触.csv',months)
    states=[]
    with summary_file.open(encoding='utf-8-sig') as f:
        for v in csv.DictReader(f):
            freq=next(m['line'] for m in hyp['methods'] if m['variant']==v['版本'])
            count=sum(line==freq and reason=='IN_PERIOD' for line,d,reason,_ in schedule)
            check(count==int(v['段内可检查期数']) and v['已开放期数']=='0','time')
            states.append(dict(method=v['版本'],periods=count,pool_gaps=v['同池有基础缺口期数'],top_gaps=v['前20有基础缺口期数'],
               evidence='旧长线开发覆盖34期，其中33个月用于三榜共同汇总' if freq=='long' else '旧长线范围不证明短线曾使用或从未使用',
               status='不能按独立段认定' if freq=='long' else '独立性未证',permitted=False))
    check(len(states)==5 and sorted(s['periods'] for s in states)==[34]*3+[750]*2,'scope')
    save(td/'五榜独立性资格.csv',states)
    write(td/'验证条件.json',dict(registered=reg['registered_utc'],cohorts=hyp['cohorts'],statistics=hyp['statistics'],
        origin='既有预注册原文，未启动前向采集，当前未获准打开比较段。',opened_by_this_job=False))
    return pins,dict(months=36,legacy_common=35,usable_calendar=34,legacy_covered=34,legacy_common_inside=33,ready=0,methods=5)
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

