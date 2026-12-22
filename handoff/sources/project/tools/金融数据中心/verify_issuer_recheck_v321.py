"""Independently audit two incremental days and all window differences without label values."""
from issuer_recheck_v321 import *
from verify_trial_v32 import rows
from comparison_scope_v321 import compare
from verify_qualified_windows_v321 import flags,KEYS
from qualified_windows_v321 import a
SOURCE=Path(__file__).resolve()
VERIFY=DEST/('独立主体复核-'+sha(SOURCE)[:12]+'.json')
def check_issuer(db):
    guard(DEST)
    setup(db)
    proof=read(PROOF)
    check(sha(PROOF)=='f6f6e199d3a6f329ec9ef15219b1dc2ddc2ea40a453f4d580e4f0b09e01a5972' and proof['code']==sha(FILE),'version')
    for name,h in proof['pins'].items():check(sha(Path(name))==h,'inputs')
    for name,h in proof['files'].items():check(sha(DEST/name)==h,name)
    q=db.execute
    for path,view in [(PATCH/'patch.parquet','before0'),(DEST/'patch.parquet','patch'),(DEST/'combined.parquet','combined'),
                      (PATCH/'combined.parquet','previous'),(DEST/'新增patch.parquet','change0'),(DEST/'关联明细.parquet','links0'),
                      (PANEL.parent/'2019每日.parquet','prior'),(OUT/'dual.parquet','all0')]:
        db.read_parquet(str(path)).create_view(view)
    q('create temp view staged as select * from change0 union all select * from before0')
    compare(db,'staged','patch')
    q("create temp view original_links as select * from all0 where deal and linked_ids=1 and title_kind='SHARE_TITLE'")
    cols=','.join(r[0] for r in q('describe original_links').fetchall())
    q('create temp view links as select '+cols+' from links0')
    compare(db,'original_links','links')
    filings=proof['filings']
    for t,s,acc,notice in q('select distinct ticker_hint,sid,acc,accession from links0 where reason is null').fetchall():
        v=filings[t]
        check((s,acc,notice)==(v['sid'],v['accession'],v['notice']) and verify_doc(v['relative'])['sha256']==v['sha256'],'source')
    v=filings['ONCE']
    text=clean((RAW/v['relative']).read_text(errors='replace'))
    check('On December 17, 2019, the Merger was completed' in text and 'Spark Therapeutics' in text and
       'suspend trading of the Shares effective as of the close of trading on December 17, 2019' in text,'closure')
    check(q("""select d from links0 where sid='SHARADAR:187417' and accepted8<=cutoff and accepted25<=cutoff
      and best is not null order by d""").fetchall()==[('2019-12-16',),('2019-12-17',)],'signal timing')
    check(q("""select count(*),count(distinct(d,sid)),countif(c.reason='SEC_IDENTITY_REVIEW'),
        countif((c.reason is not distinct from 'SEC_IDENTITY_REVIEW')<>(c.sid='SHARADAR:187417'))
        from change0 c join prior p using(d,sid,ticker_hint)""").fetchall()==[(4818,4818,2,0)],'keys')
    check(q("select count(*) from prior where d in ('2019-12-16','2019-12-17')").fetchall()==[(4818,)],'complete dates')
    for b in ['up','down']:
        check(not q(f"""with retained as (select d,sid,row_number() over(partition by d order by {b}_rank) place,
         rank() over(partition by d order by {b}_pct)*2-1+count(*) over(partition by d,{b}_pct) twice,
         count(*) over(partition by d) n from prior where d in ('2019-12-16','2019-12-17')
          and {b}_rank is not null and sid<>'SHARADAR:187417')
          select 1 from change0 c left join retained r using(d,sid) join prior p using(d,sid)
          where c.{b}_rank is distinct from place or (c.{b}_pct is null)<>(place is null)
          or abs(c.{b}_pct-50.*twice/n)>1e-8 or c.{b}_count<>p.{b}_count-1 or
          (p.{b}_rank<=20 and c.{b}_rank is distinct from p.{b}_rank) limit 1""").fetchall(),'position '+b)
    check(q("""select count(*),countif(c.scored<>p.scored),countif(c.top_missing<>p.top_missing),
          sum(p.missing-c.missing) from previous p join combined c using(branch,signal_day,horizon)""").fetchall()==[(23712,16,0,10)],'window effect')
    # Previous matrix already has its own independent receipt. Check only new contributions, then all keys.
    from verify_merger_review_v321 import AUDIT as previous_audit
    check(sha(previous_audit)=='d06459c7ac39c42fdf28046df70f7fdc833c3c65a720b55f6781489a7b69d2f1','earlier review')
    def calendar(name):
        cur=q('select * from '+name)
        keys=[x[0] for x in cur.description]
        return {(r[5],str(r[1]),r[2]):dict(zip(keys,r)) for r in cur.fetchall()}
    before=calendar('previous')
    after=calendar('combined')
    db.read_parquet(str(a.OUT/'2019/日期证据.parquet')).create_view('dt')
    contributions=q("""select signal_day,horizon,x.state,y.state,x.primary_zero,y.primary_zero,
        x.invalid_open,y.invalid_open,x.invalid_volume,y.invalid_volume,x.cmp,y.cmp,y.c2-x.c2
        from dates t join dt x on x.sid=187417 and x.d=t.entry::date
        join dt y on y.sid=x.sid and y.d=t.endpoint::date
        where freq='short' and signal_day in ('2019-12-16','2019-12-17')""").fetchall()
    n=0
    for d,h,*args in contributions:
        for b in ('up','down'):
            cell=before[b,str(d),h]
            cell['scored']-=1
            for k,v in zip(KEYS,flags(*args)):cell[k]-=v
            n+=1
    check(not rows(DEST/'前20影响.csv') and n==16 and len(before)==23712 and before==after,'full matrix')
    changed=q("""select d,count(*),max(up_count),countif(up_rank is not null) from change0 group by 1 order by 1""").fetchall()
    check(all(a==b for d,n0,a,b in changed),'denominator')
    result=dict(source=sha(PROOF),code=sha(SOURCE),new_dates=list(map(list,changed)),affected_windows=16,windows=23712,
      checks=n,member_changes=0,formal=False,returns_read=False,labels_released=False,
      scope='复读 ONCE 合并与停牌请求，按原次序和并列组复核追涨反转两榜，从已独立复验的前版矩阵扣减两日贡献并逐字段核对全期窗口。不含收益。')
    if not VERIFY.exists():write(VERIFY,result)
    check(read(VERIFY)==result,'readback')
    record('04',VERIFY)
    print(VERIFY,sha(VERIFY),changed,n)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:check_issuer(db)
