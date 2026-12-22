"""Reconcile missing observation keys against the revised ranks. Filing times never feed selection."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,guard,read,sha,write,external_output_lock
from normalize import connect
from trial_v32 import bind,record,csvfile
from qualified_windows_v321 import REPORT as WINDOWS,PANEL,setup,FAMILY
from terminal_links_v32 import REPORT as LINKS
from verify_qualified_windows_v321 import RESULT

CODE=Path(__file__).resolve()
OUT=WINDOWS.parent/('缺口时点-'+sha(CODE)[:12])
REPORT=OUT/'时点核对.json'
BOUND={WINDOWS:'3725d9b8107d5e3823ef14b2ffd403b4d17545183060e12b1eabb3a86812ccb7',
       PANEL:'4d2cc499335bfd0c168d72c271ec2d0afad161b985b45ac522108c7d33a349f3',
       LINKS:'c931d7ea024e6db8b7336aa8d768935beec535066c76640d96981d1cdc12bfe9',
       RESULT:'0880efc888eeb123d69af7bdd2d56a70f1c26a53223c4325670ee0814431cdb4'}


def attach(db,pins):
    def src(meta,k):
        return bind(meta.parent/k,read(meta)['files'][k],pins)
    for p,h in BOUND.items():
        bind(p,h,pins)
        check(read(p)['returns_read'] is False,'sealed')
    check(not read(WINDOWS)['authority_to_open'] and not read(RESULT)['labels_released'],'unreleased')
    for k in ['原缺口映射','表单核对','交易所原件']:
        db.read_parquet(src(LINKS,k+'.parquet')).create_view(k)
    parts=[]
    for y,h in read(WINDOWS)['parts'].items():
        p=WINDOWS.parent/y/'回执.json'
        bind(p,h,pins)
        parts.append(src(p,'newmatrix.parquet'))
    db.read_parquet(parts).create_view('matrix')
    for k in ['月末','每日']:
        db.read_parquet([src(PANEL,y+k+'.parquet') for y in read(WINDOWS)['parts']]).create_view(k)
    q=db.execute
    q("""create temp table pairs as select d::date signal_day,split_part(sid,':',2)::int sid,ticker_hint,
           'long' freq,cm_rank p1,cg_rank p2,eq_rank p3 from 月末 where cm_rank is not null
        union all select d::date,split_part(sid,':',2)::int,ticker_hint,'short',up_rank,down_rank,null
           from 每日 where up_rank is not null""")
    q("""create temp table open_issues as select g.*,p.p1,p.p2,p.p3,p.ticker_hint,d.cohort,d.cutoff,d.entry,d.endpoint
        from 原缺口映射 g join pairs p using(freq,signal_day,sid) join dates d using(freq,signal_day,horizon,reason)""")
    check(not q("""select 1 from open_issues where eligible or resolved or ticker_hint is distinct from ticker
        or start_d is distinct from entry::date or stop_d is distinct from endpoint::date or (entry_key='ONE_KEY' and exit_key='ONE_KEY')
        or (stage='ENTRY_AFTER_LAST' and last_d>=start_d) or (stage='ENTRY_AT_LAST' and last_d<>start_d)
        or (stage='END_DURING_WINDOW' and not (start_d<last_d and last_d<stop_d)) limit 1""").fetchall(),'gap evidence')
    q("""create temp table notices as select sid,last_d,accession acc,form,accepted_utc::timestamptz ts,
        registry_ok and title_kind='SHARE_TITLE' and matched_ids=1 focused,'EXCHANGE' kind
        from 交易所原件 union all select sid,last_d,acc,form,accepted::timestamptz,vintage='BOTH',
        case when deal and venue then 'BOTH' when deal then 'DEAL' else 'VENUE' end
        from 表单核对 where deal or venue""")
    check(not q("select 1 from notices where ts is null or acc is null limit 1").fetchall(),'clock')
    q("""create temp table signals as select distinct sid,last_d,cutoff,entry from open_issues where stage!='NO_CALENDAR'""")
    q("""create temp table evidence as select sid,last_d,cutoff,entry,
        string_agg(distinct acc,',' order by acc) filter(ts<=cutoff) by_cutoff,
        string_agg(distinct acc,',' order by acc) filter(ts>cutoff and ts<=entry) by_open,
        string_agg(distinct acc,',' order by acc) filter(ts>entry) later,
        min(ts) filter(kind='EXCHANGE' and focused) first_title,
        min(ts) filter(kind!='EXCHANGE' and focused) first_issuer,
        min(ts) first_notice
        from signals left join notices using(sid,last_d) group by all""")
    q("""create temp table issues as select a.* exclude(eligible,resolved,ticker_hint),e.* exclude(sid,last_d,cutoff,entry),
        case when stage='NO_CALENDAR' then 'NO_CALENDAR' when by_cutoff is not null then 'BY_CUTOFF'
             when by_open is not null then 'AFTER_CUTOFF_BY_ENTRY' when later is not null then 'AFTER_ENTRY'
             else 'NO_MATCH_IN_INDEX' end clock_bucket,
        coalesce(p1<=20 or p2<=20 or p3<=20,false) affects_top
        from open_issues a left join evidence e using(sid,last_d,cutoff,entry)""")
    q("""create temp table detail as select *,case when freq='short' then 'up' else 'cm' end branch,p1 pos from issues
        union all select *,case when freq='short' then 'down' else 'cg' end,p2 from issues
        union all select *,'eq',p3 from issues where freq='long'""")
    check(not q("""with g as (select branch,signal_day,horizon,count(*) n,countif(pos<=20) leaders from detail group by all)
       select 1 from matrix full join g using(branch,signal_day,horizon)
       where missing is distinct from coalesce(n,0) or top_missing is distinct from coalesce(leaders,0) limit 1""").fetchall(),'windows')
    check(q('select count(*)=count(distinct(sid,signal_day,freq,horizon)) from issues').fetchall()==[(True,)],'unique')


def build(db,tmp):
    pins=setup(db)
    attach(db,pins)
    q=db.execute
    q("""copy (select * from issues order by freq,signal_day,horizon,sid) to ? (format parquet,compression zstd)""",
        [str(tmp/'同池缺口.parquet')])
    for name,sql in [
        ('主期限前20',"""select branch,cohort,signal_day,pos,sid,ticker,cutoff,entry,endpoint,last_d,stage,clock_bucket,
         by_cutoff,by_open,later,first_title,first_issuer from detail where reason='IN_PERIOD' and horizon=1 and pos<=20
         order by branch,signal_day,pos"""),
        ('分段缺口',"""select freq,cohort,reason,horizon,stage,clock_bucket,count(*) windows_n,count(distinct sid) securities,
             countif(affects_top) top_windows from issues group by all order by 1,2,3,4,5,6"""),
        ('主期限对照',"""select branch,cohort,count(*) periods,countif(seats<20) insufficient,
         countif(seats=20 and top_missing>0) missing_top,countif(seats=20 and top_missing=0 and missing>0) missing_pool_only,
         countif(seats=20 and missing=0) all_endpoints,countif(seats=20 and missing=0 and zero_volume+bad_volume+bad_open=0) no_volume_or_open_flag,
         sum(scored) score_n,sum(missing) missing_n,sum(top_missing) top_missing_n from matrix
         where reason='IN_PERIOD' and horizon=1 group by all order by 1,2""")]:
        r=q(sql)
        csvfile(tmp/(name+'.csv'),[[c[0] for c in r.description],*r.fetchall()])
    total=q("""select count(*),count(distinct sid),countif(affects_top),countif(stage='NO_CALENDAR') from issues""").fetchall()[0]
    primary=q("""select freq,stage,clock_bucket,count(*),countif(affects_top),countif(first_title<=cutoff),countif(first_issuer<=cutoff)
        from issues where reason='IN_PERIOD' and horizon=1 group by all order by 1,2,3""").fetchall()
    return dict(program=sha(CODE),pins=pins,files={f.name:sha(f) for f in tmp.iterdir()},total=list(total),
        primary=list(map(list,primary)),formal=False,returns_read=False,authority_to_open=False,
        scope='仅检查缺口与当时的申报受理时钟。统计以频率、信号日、永久号、期限去重，前20跨榜去重。25-NSE 及附近 8-K 2.01 或 3.01 仅供追查。交易所窗口为末报价日前14至后45日，发行人为前7至后14日。受理不能证明披露、收件、退市生效或结算。禁止用于回删原榜。')


def main():
    guard(OUT,2<<30)
    with TemporaryDirectory(dir=OUT.parent) as td,connect() as db:
        tmp=Path(td)/'out'
        tmp.mkdir()
        doc=build(db,tmp)
        write(tmp/REPORT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/k)==v for k,v in doc['files'].items()),'readback')
        record('04',REPORT)
        print(REPORT,sha(REPORT),doc['total'],doc['primary'])


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
