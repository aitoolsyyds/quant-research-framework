"""Replay annual-only research rankings without changing frozen multi-branch results."""
from history_direct_ary_v321 import *
from history_direct_ary_v321 import OUT as DATA
from comparison_scope_v321 import setup,counts,KEY,METRICS,a
from history_boards_v32 import twice,positions,ratio
from itertools import groupby
from verify_trial_v32 import rows
SCRIPT=Path(__file__).resolve()
ROOT0=DATA/('年度分榜-'+sha(SCRIPT)[:12])
RANKS=ROOT0/'核对.json'
FIELDS=('g','cm','cg','eq')

def attach_data(db,pins):
    bind(PROOF0,'a3d0f6572377d7b12ab23c4dc8ba1eebc45413578ab8c490484da7630c6b228f',pins)
    check(sha(FILE)==read(PROOF0)['program'] and not read(PROOF0)['returns_read'],'clock')
    for k in ('complete','evidence'):
        n=k+'.parquet'
        db.read_parquet(bind(DATA/n,read(PROOF0)['files'][n],pins)).create_view(k)
    load_inputs(db,pins)
    check(not db.execute("""select 1 from board b full join complete c using(d,sid) where b.cutoff is distinct from c.cutoff
      or b.m_rank is distinct from c.m_rank or b.g_rank is distinct from c.g_rank or b.eq_rank is distinct from c.eq_rank limit 1""").fetchall(),'input alignment')
    db.read_parquet(bind(DEST/'combined.parquet',read(PROOF)['files']['combined.parquet'],pins)).create_view('prior_windows')
def reconcile(db,pins,tmp):
    q=db.execute
    files=[bind(Path(p),h,pins) for p,h in read(win.REPORT)['source'].items() if p.endswith('/hits.parquet')]
    check(len(files)==71,'quarters')
    db.read_parquet(files).create_view('num')
    q("""create temp table recon as with k as (select distinct idx,accession,replace(reportperiod,'-','') day0,gp,assets from complete where status='DIRECT_ARY')
      select k.idx,count(distinct value::decimal(32,4)) filter(tag='GrossProfit') ng,count(distinct value::decimal(32,4)) filter(tag='Assets') na,
      min(value::decimal(32,4)) filter(tag='GrossProfit') gross,min(value::decimal(32,4)) filter(tag='Assets') balance from k left join num n on n.adsh=k.accession and k.day0=n.ddate
        and n.uom='USD' and coalesce(n.segments,'')='' and coalesce(n.coreg,'')='' and starts_with(version,'us-gaap/')
        and ((tag='Assets' and qtrs='0') or (tag='GrossProfit' and qtrs='4')) group by 1""")
    check(q("""select count(*),countif(ng=1 and na=1),countif(ng>1 or na>1 or gross<>gp::bigint or balance<>assets::bigint)
        from recon join complete using(idx) where status='DIRECT_ARY'""").fetchall()==[(89716,77009,0)],'SEC comparison')
    q("copy (select * from recon order by idx) to ? (format parquet,compression zstd)",[str(tmp/'季包比对.parquet')])
    check(not q("""select 1 from complete c join rawgp r using(idx) left join 原报时间引用 l using(idx)
       where c.status='DIRECT_ARY' and (r.alert or c.gp<>r.gp or c.assets<>r.assets or c.sid<>r.security_id or
       r.cik<>c.cik or c.accepted is distinct from l.received_from or c.accession is distinct from l.accession) limit 1""").fetchall(),'prior references')
def rank(db):
    q=db.execute
    result=q("""select d,sid,gp,assets,m_rank,x,y from complete c join (select d,sid,x,y from board) using(d,sid)
       where status='DIRECT_ARY' order by d,sid""").fetchall()
    output=[]
    for d,rs in groupby(result,lambda r:r[0]):
        a0=list(rs)
        gross={s:Fraction(int(g),int(a)) for _,s,g,a,_,_,_ in a0}
        pairs={s:ratio(x,y) for _,s,g,a,m,x,y in a0 if m}
        gp,cm,cg=twice(gross),twice(pairs),twice({s:gross[s] for s in pairs})
        scores=[gp,cm,cg,{s:(cm[s]+cg[s])/2 for s in pairs}]
        order=[positions(v) for v in scores]
        for s in gross:
            row=[d,s,str(gross[s]),float(gross[s])]
            for v,p in zip(scores,order):row.extend([p.get(s),50.*v[s]/len(v) if s in v else None])
            output.append(row)
    cols=['d','sid','exact_gp','direct_ratio']+[f+'_'+k for f in FIELDS for k in ['rank','pct']]
    types=['varchar']*3+['double']+['int','double']*4
    q('create temp table scored as select '+','.join('unnest(?::'+t+'[]) '+n for t,n in zip(types,cols)),[list(c) for c in zip(*output)])
    q("""create temp table ary_ranked as select c.* exclude(g_rank,eq_rank),c.g_rank old_g,c.eq_rank old_eq,b.cm_rank old_cm,
        b.cg_rank old_cg,b.m_pct,b.m_count,b.momentum_raw,b.mom_gap,b.venue_issue,b.identity_hint,s.* exclude(d,sid),
        count(s.g_rank) over(partition by d) g_count,count(s.eq_rank) over(partition by d) paired,
        if(z.ng=1 and z.na=1,'FACTS_AND_PACKAGE',if(s.sid is not null,'FACTS_ONLY',null)) support
        from complete c join board b using(d,sid) left join scored s using(d,sid) left join recon z on c.idx=z.idx""")
    check(q("""select count(*),count(distinct(d,sid)),count(distinct d),count(g_rank),count(eq_rank)
      from ary_ranked""").fetchall()==[(346942,346942,132,89716,54732)],'rank coverage')
    check(not q("""select 1 from ary_ranked where (status='DIRECT_ARY')<>(g_rank is not null)
       or (m_rank is not null and g_rank is not null)<>(eq_rank is not null)
       or abs((cm_pct+cg_pct)/2-eq_pct)>1e-8 limit 1""").fetchall(),'overlap')
def calendars(db,pins,tmp):
    q=db.execute
    days=[]
    for y,h in read(a.REPORT)['parts'].items():
        r=a.OUT/y/'核对.json'
        bind(r,h,pins)
        path=r.parent/'日期证据.parquet'
        days.append(bind(path,read(r)['files'][path.name],pins))
    db.read_parquet(days,filename=True).create_view('dayfile')
    q("""create temp view flags0 as select *,regexp_extract(filename,'/([0-9]{4})/日期证据',1) yr from dayfile""")
    q("""create temp table paired as select 'long' freq,d::date signal_day,cutoff,split_part(sid,':',2)::int sid,
        cm_rank,cg_rank,eq_rank,old_cm,old_cg,old_eq from ary_ranked where old_eq is not null or eq_rank is not null""")
    q("""create temp table points as select freq,signal_day,horizon,reason,cohort,r.sid,cm_rank,cg_rank,eq_rank,old_cm,old_cg,old_eq,
        x.state entry_key,coalesce(y.state,'NO_CALENDAR') exit_key,x.primary_zero zero1,y.primary_zero zero2,
        x.invalid_open bad1,y.invalid_open bad2,x.invalid_volume vbad1,y.invalid_volume vbad2,
        x.cmp cmp1,y.cmp cmp2,y.c2-x.c2 n_end_event from paired r join dates d using(freq,signal_day,cutoff)
        join flags0 x on x.yr=year(signal_day)::varchar and r.sid=x.sid and x.d=d.entry::date
        left join flags0 y on y.yr=year(signal_day)::varchar and r.sid=y.sid and y.d=d.endpoint::date""")
    check(q('select count(*)=4*(select count(*) from paired) from points').fetchall()==[(True,)],'join size')
    q('create temp table branches as '+' union all '.join(f"select *, '{k}' branch,old_{k} oldpos,{k}_rank pos from points" for k in FIELDS[1:]))
    q("create temp table base as select * from prior_windows where freq='long'")
    from comparison_scope_v321 import compare as equal
    for name,k in [('audit','oldpos'),('current0','pos')]:
        q(f"""create or replace temp table stats as select {KEY},branch,count({k}) scored,countif({k}<=20) seats,
          {counts(k+' is not null')},{','.join(f'countif({k}<=20 and ({v})) top_{u}' for u,v in METRICS.items())}
          from branches group by all""")
        q(f"""create temp table {name} as select {KEY},branch,start_d,stop_d,total,s.scored,s.seats,
          {','.join('s.'+v+',s.top_'+v for v in METRICS)} from base join stats s using({KEY},branch)""")
    equal(db,'base','audit')
    check(q('select count(*),countif(seats<>20) from current0').fetchall()==[(1584,0)],'windows')
    q("copy (select * from current0 order by branch,signal_day,horizon) to ? (format parquet,compression zstd)",[str(tmp/'同池窗口.parquet')])
    q("""copy (select * from points where eq_rank is not null and (entry_key!='ONE_KEY' or exit_key!='ONE_KEY')
          order by signal_day,horizon,sid) to ? (format parquet,compression zstd)""",[str(tmp/'同池缺口.parquet')])
def main():
    guard(ROOT0,6<<30)
    with connect() as db,TemporaryDirectory(dir=DATA) as td:
        pins=setup(db)
        tmp=Path(td)/'stage'
        tmp.mkdir()
        attach_data(db,pins)
        reconcile(db,pins,tmp)
        rank(db)
        calendars(db,pins,tmp)
        q=db.execute
        q("copy (select * from ary_ranked order by d,sid) to ? (format parquet,compression zstd)",[str(tmp/'月末全榜.parquet')])
        changes=[]
        for k in FIELDS:
            changes.extend(q(f"""select d,'{k}',count(old_{k}),count({k}_rank),countif(old_{k}<=20),
                countif({k}_rank<=20),count(*) filter(old_{k}<=20 and {k}_rank<=20),
                count(*) filter({k}_rank<=20 and post_update) from ary_ranked group by 1 order by 1""").fetchall())
        csvfile(tmp/'分支对照.csv',['月末 分支 原可评 年报可评 原席位 年报席位 共同成员 年报席位中供应商后更新'.split(),*changes])
        summary=q("""select branch,sum(scored),sum(missing),sum(seats),sum(top_missing) from current0 where horizon=1 group by 1 order by 1""").fetchall()
        doc=dict(program=sha(SCRIPT),pins=pins,files={p.name:sha(p) for p in tmp.iterdir()},
            summary=list(map(list,summary)),formal=False,returns_read=False,labels_released=False,
            scope='对照分支。仅使用 SEC 原报直核金额，年报取代混合年季口径重排全部月末。收件与后续供应商修订未验收，HELD_CLOCK。不得作为预注册主检验、当期实际名单或可投资建议。')
        write(tmp/RANKS.name,doc)
        if not ROOT0.exists():tmp.rename(ROOT0)
        check(read(RANKS)==doc and all(sha(ROOT0/k)==v for k,v in doc['files'].items()),'readback')
        record('05',RANKS)
        print(RANKS,sha(RANKS),summary)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
