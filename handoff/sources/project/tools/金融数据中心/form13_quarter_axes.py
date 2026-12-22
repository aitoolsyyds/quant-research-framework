"""Trace independently reconstructed Q3 positions through both reported axes, keeping partial groups separate."""
from collections import Counter
from pathlib import Path
import tempfile
from center import M,V,guard,check,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from normalize import connect
from evidence import acquisition,save_new
from quote_check import checked_manifest
from holding_totals import TYPES,AXES
from form13_key_audit import OUT as AUDIT,DAY,REVIEW,POLICY as BASE
from form13_key_gaps import OUT as GAPS

SCRIPT=Path(__file__)
OUT=WORK/'季度原件双向勾稽'/sha(SCRIPT)[:16]/AUDIT.parent.name
PROOF=AUDIT/'原件回放/覆盖.json'
KEYS=PROOF.parent/'核验索引.parquet'
POLICY=dict(BASE,目标='在真实季度持仓分母下逐证券、逐管理人核验八类明细与汇总，定位差异及其影响。',
 输入='D010、D011、D012、原件核验索引以及披露和版本限制。使用显示值的十进制整数单位。',
 判断规则='明细金额按百万美元、数量按千转换。完整分组才比较对应的 SEC 明细合计，缺件无合计。总额仅聚合金额。',
 业务边界='候选关联会受其他管理人、保密、省略头寸、不同股权及单位影响。未配对不等于缺报。原始及派生值不变。',
 输出='每个持仓类别、每个汇总行的覆盖、关联风险、金额差和数量差。保留空组及不能比较的原因。',
 独立验收='从明细键另行逐项累计并核对汇总。对空组、有缺件组和完整组以及边界作独立检查。')
def base():
    a=read(PROOF)
    check(sha(PROOF)=='da29a08b76f43dc8ecdb65e14b2b323912a1b856f57a26f02661e0d1a9642d92'
        and a['sha256']==sha(KEYS) and a['binding']==sha(AUDIT/'规则.json')
        and read(AUDIT/'规则.json')['source']==sha(GAPS/'全部未配/缺口.json')
        and sha(REVIEW/'管理人.json')==read(REVIEW/'完整性.json')['refs']['管理人.json'],'核验索引')
    tables=acquisition()['tables']
    paths={}
    for name in ['holdings',*AXES]:
        paths[name]={f:h for f,h in checked_manifest(name,tables).items() if '/year=2026/' in f}
        check(paths[name],'缺分区 '+name)
    return dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,proof=sha(PROOF),
         paths=paths,people=sha(REVIEW/'管理人.json'),day=DAY,eligible=False)
def setup(db,config):
    q=db.execute
    db.read_parquet(str(KEYS),hive_partitioning=False).create_view('replay')
    for name,paths in config['paths'].items():
        db.read_parquet(list(paths),hive_partitioning=False).create_view(name)
    q('create temp table risk(investorid varchar primary key, attention boolean,blocked boolean)')
    db.executemany('insert into risk values (?,?,?)',[(x['vendor']['id'],bool(x['risks']),not x['candidate'])
           for x in read(REVIEW/'管理人.json').values()])
    q("""create temp table detail as select h.investorid,h.ticker,h.securitytype,r.method,r.accession_number,r.cusip,
       r.numeric_test,r.n_lines,r.n_shared,r.classes,k.attention,k.blocked,
       (h.value::decimal(21,1)*1000000)::bigint cash,(h.units::decimal(21,1)*1000)::bigint qty,
       cash+r.cash_delta reported_cash,qty+r.unit_delta reported_qty
       from holdings h join replay r using(investorid,ticker,securitytype)
       join risk k using(investorid) where h.date=?""",[DAY])
    n=q("""select count(*),count(distinct (investorid,ticker,securitytype)),
       countif(method='UNPAIRED'),countif(numeric_test='OUTSIDE'),countif(blocked),
       countif(blocked and reported_cash is not null),countif((reported_cash is null)<>(method='UNPAIRED')),
       countif((reported_qty is null)<>(method='UNPAIRED')) from detail""").fetchone()
    check(n==(2557930,2557930,64549,96051,8914,0,0,0),'季度范围')
def build_axis(db,folder,name,key,suffix):
    q=db.execute
    forms=[]
    for c in TYPES:
        code=c.lower()
        forms.append(f"('{c}',s.{code}{suffix}::bigint,(s.{code}value::decimal(21,1)*1000000)::bigint,(s.{code}units::decimal(21,1)*1000)::bigint)")
    q(f"""create or replace temp table official_summary as
        select s.{key} code,u.*,(s.totalvalue::decimal(21,1)*1000000)::bigint total from {name} s,
        lateral (values {','.join(forms)}) u(kind,declared_n,declared_cash,declared_qty) where date=?""",[DAY])
    q(f"""create or replace temp table sample as
        select {key} code,securitytype kind,count(*) n,sum(cash) v,sum(qty) u,
         countif(method='UNPAIRED') absent,countif(method in ('OPTION_ID','SHARE_TYPE')) hints,
         countif(numeric_test='OUTSIDE') outside_count,countif(numeric_test='BOUNDARY') edge_count,
         countif(attention or n_shared>0 or classes>1) context_rows,countif(blocked) withheld,
         sum(reported_cash) rv,sum(reported_qty) ru
         from detail group by 1,2""")
    check(not q("""select 1 from sample full join official_summary using(code,kind) where declared_n is null
        or declared_cash is null or declared_qty is null or total is null or declared_n<>coalesce(n,0)
        or (n is null and (declared_cash<>0 or declared_qty<>0)) limit 1""").fetchall(),'双向行数 '+name)
    q("""create or replace temp table parts as
       select code,kind,declared_n n,coalesce(absent,0) unpaired,coalesce(hints,0) extra,
           coalesce(outside_count,0) outside_count,coalesce(edge_count,0) edge_count,coalesce(context_rows,0) context_rows,
           coalesce(withheld,0) withheld,coalesce(v,0)-declared_cash vendor_dv,coalesce(u,0)-declared_qty vendor_du,
           case when absent=0 then rv-declared_cash end source_dv,
           case when absent=0 then ru-declared_qty end source_du
        from official_summary left join sample using(code,kind)""")
    q("""create or replace temp table entire as
        select code,sum(declared_n) n,sum(coalesce(absent,0)) unpaired,sum(coalesce(hints,0)) extra,
           sum(coalesce(outside_count,0)) outside_count,sum(coalesce(edge_count,0)) edge_count,
           sum(coalesce(context_rows,0)) context_rows,sum(coalesce(withheld,0)) withheld,
           sum(coalesce(v,0))-max(total) vendor_dv,
           case when sum(coalesce(absent,0))=0 then sum(rv)-max(total) end source_dv
        from official_summary left join sample using(code,kind) group by 1""")
    check(q("""select sum(n),sum(unpaired),sum(extra),sum(outside_count),sum(edge_count),sum(withheld),min(n)
        from entire""").fetchone()[:6]==(2557930,64549,27303,96051,39011,8914),'汇总范围')
    check(not q('select 1 from entire where n<=0 or (source_dv is null)<>(unpaired>0) limit 1').fetchall(),'汇总缺口')
    stats={}
    for view in ('parts','entire'):
        path=folder/(name+'-'+view+'.parquet')
        order='code,kind' if view=='parts' else 'code'
        q('copy (from '+view+' order by '+order+') to ? (format parquet,compression zstd)',[str(path)])
        stats[view]=dict(zip(['rows','empty','incomplete','complete','hints','alerts','cash_outside','cash_on_edge'],
           q(f"""select count(*),countif(n=0),countif(unpaired>0),countif(n>0 and unpaired=0),
           countif(extra>0),countif(outside_count>0),countif(abs(source_dv)>50000),countif(abs(source_dv)=50000)
           from {view}""").fetchone()))
    return stats
def run():
    guard(OUT,7<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    config=base()
    mark=save_new(OUT/'范围.json',config)
    dest=OUT/'勾稽'
    if not dest.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as d,connect() as db:
            folder=Path(d)
            setup(db,config)
            stats={name:build_axis(db,folder,name,key,suffix) for name,(key,_,suffix) in AXES.items()}
            files={p.name:sha(p) for p in folder.glob('*.parquet')}
            save_new(folder/'汇总.json',dict(binding=mark,files=files,stats=stats,eligible=False))
            folder.rename(dest)
    f=dest/'汇总.json'
    check(read(f)['binding']==mark and all(sha(dest/n)==h for n,h in read(f)['files'].items()),'双向回读')
    print(f,sha(f),read(f)['stats'])
if __name__=='__main__':
    with external_output_lock(M/'原件双向勾稽.lock'):run()
