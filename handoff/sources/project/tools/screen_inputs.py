"""V4 development cohort. Audit inputs only and never load holding returns."""
import hashlib
import json
import sys
import tempfile
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import quant_results_volume as volume

ROOT = volume.ROOT
OUT = ROOT / "05_数据与运行支撑/研究工作台"
CENTER = ROOT / "金融数据中心"
MGMT = CENTER / "00_执行管理"
DEV = MGMT / "V4.0五榜收益/4e52778143f50212"
FIX = MGMT / "V3.2独立收益标签/ed33ce4d8ab6fc5f/开发段名单冻结-fc839e58b27e"
CAT = "d77832ccc0e244cde03cdf0ea093177edf4f3090da0c723155b545e11b9accea"
MANIFESTS = {
    "stocks": "f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f",
    "tickers": "0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8",
    "fundamentals": "c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c",
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def save(title, data):
    raw = json.dumps(dict(data, grade="C", formal=False), sort_keys=True,
                     allow_nan=False, ensure_ascii=False, indent=2).encode()
    pin = hashlib.sha256(raw).hexdigest()
    path = OUT / f"{title}-{pin[:12]}.json"
    volume.require_external_output(path)
    if not path.exists():
        with path.open("xb") as f:
            f.write(raw)
    check(path.resolve() == path and sha(path) == pin, "receipt")
    print(path.name, pin)


def inputs(db):
    pins = {}

    def bind(p, digest):
        check(p.resolve(strict=True) == p and sha(p) == digest, str(p))
        pins[str(p)] = digest
        return str(p)

    def read(p, digest):
        return json.loads(Path(bind(p, digest)).read_bytes())

    catalog = read(OUT / f"首批新因子候选-{CAT[:12]}.json", CAT)
    check(len(catalog["candidates"]) == 6, "six")
    cfg = read(HERE / "金融数据中心/V4.0任务.json",
               "a8fb72c398ce9294b27a70d26924d55fc3a1ed44ec21255d2bacd0fb82a5d0b6")
    check(cfg["years"] == list(range(2015, 2021)) and cfg["formal"] is False, "dates")
    bind(MGMT / "V4.0任务.json", pins[str(HERE / "金融数据中心/V4.0任务.json")])
    for parent in [HERE / "金融数据中心", MGMT]:
        bind(parent / "V4.0执行手册.md", cfg["manual"])
    f = read(FIX / "开封前核对.json", cfg["freeze"])["files"]
    db.read_csv(bind(FIX / "开发段日期与分母.csv", f["开发段日期与分母.csv"])).create_view("dates0")
    db.read_parquet(bind(FIX / "开发段固定名单.parquet", f["开发段固定名单.parquet"])).create_view("roster")
    for group, digest, name, view in [
        ("行业与规模-3a20cf49ff98", "75c47d4fd2d69b2b2444b02856614290fa3569c400cd7b6783f6415ade6fa8f1",
         "历史行业及资产规模.parquet", "filings"),
        ("合伙份额原件复核-584380d99d3e", "3d3dfb7e14c4b0cf20c5b493e532d6d059530bc0d53a3b3820a64fb9db5127a4",
         "普通股资格隔离.csv", "exceptions")]:
        parent = DEV / group
        meta = read(parent / "复验.json", digest)
        check(meta["grade"] == "C" and meta["formal"] is False, "evidence")
        loader = db.read_csv if name.endswith(".csv") else db.read_parquet
        loader(bind(parent / name, meta["files"][name])).create_view(view)
    cal = bind(ROOT / "因子历史库/规划与交接/2015-2025/交易日.csv",
               "fb09b0b4d615bb215e3bcaceeedb138997030cd59fa43d72b20bc4e34a862808")
    db.read_csv(cal).create_view("calendar0")
    for name, digest in MANIFESTS.items():
        base = CENTER / "02_标准化数据" / name / "20261213-r1"
        paths = []
        for p, h in read(base / "manifest.json", digest)["files"].items():
            if name != "tickers" and not any(f"/year={y}/" in p for y in cfg["years"]):
                continue
            check(Path(p).is_relative_to(base), "path")
            paths.append(bind(Path(p), h))
        check(len(paths) == (1 if name == "tickers" else 6), name)
        db.read_parquet(paths, hive_partitioning=False).create_view(name)
    return pins


def cohort(q):
    q("""create temp table w as select lane,d,cutoff,entry,endpoint,observed,scored_n
         from dates0 where horizon=1""")
    check(q("""select lane,count(*),count(distinct d),sum(observed),sum(scored_n),
        countif((d>=date '2015-01-01' and d<=cutoff::date and cutoff<entry and entry<endpoint
        and endpoint::date<=date '2020-12-31') is not true) from w group by lane order by lane""").fetchall()
        == [('long',70,70,166408,27698,0),('short',1508,1508,3589461,2462365,0)], "scope")
    check(not q("""select w.lane,w.d from w left join roster f using(lane,d) group by w.lane,w.d
       having count(f.sid)<>count(distinct f.sid) or countif(f.scored)<>max(w.scored_n)
       or countif(not outlier)<>max(w.observed) or countif(f.scored and outlier)>0""").fetchall(), "keys")
    q("""create temp table cal as select trade_date::date d,row_number() over(order by trade_date) n
        from calendar0 where year(trade_date::date) between 2015 and 2020""")
    check(q("select count(*),count(distinct d) from cal").fetchone() == (1511,1511), "calendar")
    q("""create temp table pool as with ids as
       (select 'SHARADAR:'||permaticker sid,ticker from tickers where "table"='stocks')
       select f.lane,f.d,f.sid,f.ticker,w.cutoff,cm,cg,eq,up_r,down_r,
       i.sid is not null id_ok,e.sid is not null held
       from roster f join w using(lane,d) left join ids i using(sid,ticker)
       left join exceptions e on f.lane='short' and e.signal=f.d and f.sid=e.sid and e.ticker=f.ticker
       where f.scored""")
    check(q("""select count(*),count(distinct (signal,sid)),count(distinct sid),
             countif(ordinary_research is distinct from 'ISOLATE') from exceptions""").fetchone()
          == (12779,12779,15,0), "LP")
    check(q("""select count(*),countif(held),countif(held and down_r<=20),countif(held and up_r<=20)
             from pool""").fetchone() == (2490063,12779,206,157), "reconcile")
    check(q("""select count(*),count(distinct (p.d,p.sid)),countif((accepted<=p.cutoff and clock_ok
        and p.cutoff=f.cutoff and p.cm=f.cm and p.cg=f.cg and p.eq=f.eq) is not true)
        from pool p join filings f using(d,sid,ticker) where lane='long'""").fetchone()
        == (27698,27698,0), "SEC")


def accounting(q):
    q("""create temp table annual as
       select ticker,date::date pub,reportperiod::date period_end,lastupdated::date updated,
       try_cast(assets as double) a,try_cast(ncfo as double) cf,try_cast(cashneq as double) cash,
       try_cast(revenue as double) sales from fundamentals where dimension='ARY'
       and date::date between date '2015-01-01' and date '2020-12-31' and reportperiod::date<=date::date""")
    q("""create temp table fin as with single_report as (
       select f.d,f.sid,f.ticker,p.id_ok,f.accepted,f.cutoff,a.* exclude(ticker)
       from filings f join pool p using(d,sid,ticker) left join annual a on f.ticker=a.ticker
         and f.reportperiod::date=a.period_end and a.pub=f.file_day::date and a.pub<=f.d
       where p.lane='long'
       qualify count(*) over(partition by f.d,f.sid)=1),
       pairs as (select s.*,b.sales lag_sales,b.updated lag_update,b.pub lag_pub
       from single_report s left join annual b on b.ticker=s.ticker and b.pub<s.pub
       and s.period_end-b.period_end between 350 and 380
       qualify count(*) over(partition by s.d,s.sid)=1)
       select p.d,p.sid,s.pub,s.updated,s.cf,s.cash,s.a,s.sales,b.lag_sales,b.lag_update,b.lag_pub,
       coalesce(s.id_ok and s.pub is not null and s.accepted<=s.cutoff,false) matched
       from pool p left join single_report s using(d,sid,ticker) left join pairs b using(d,sid,ticker)
       where p.lane='long'""")
    return q("""select count(*) total,countif(matched) filing_match,countif(matched and updated>d) updated_later,
        countif(matched and isfinite(a) and a>0 and isfinite(cf)) ocf_at,
        countif(matched and isfinite(a) and a>0 and isfinite(cash) and cash>=0) cash_at,
        countif(matched and isfinite(sales) and isfinite(lag_sales) and lag_sales>0) sale_gr1,
        countif(matched and lag_pub is not null and lag_update>d) prior_updated_later
        from fin""")


def market(q):
    q("""create temp table bars as with priced as (
        select ticker,date::date d,try_cast(high as double) h,try_cast(low as double) l,
        try_cast(close as double) c,try_cast(closeadj as double) adj,try_cast(volume as double) v,
        lastupdated::date updated from stocks semi join (select distinct ticker from pool) using(ticker))
        select *,coalesce(isfinite(h) and isfinite(l) and isfinite(c) and l>0 and c between l and h,false) good,
        coalesce(isfinite(v) and v>0,false) traded from priced join cal using(d)""")
    check(not q("select 1 from bars group by ticker,d having count(*)>1 limit 1").fetchall(), "duplicate quote")
    q("""create temp table daily as with roll as (
        select ticker,d,updated,good,traded,h=l flat,
        countif(good and traded) over r valid_n,
        countif(good and v=0) over r zero_n
        from bars window r as (partition by ticker order by n range between 19 preceding and current row))
        select p.d,p.sid,p.held,p.id_ok,b.* exclude(ticker,d) from pool p left join roll b using(ticker,d)
        where lane='short'""")
    q("""create temp table months as select p.d,p.sid,p.id_ok,countif(b.c>0 and isfinite(b.c)) np,
         countif(b.adj>0 and isfinite(b.adj)) na,min(c) mn,max(c) mx,
         countif(b.d=p.d and b.c>0 and isfinite(b.c)) end_ok
         from pool p left join bars b on b.ticker=p.ticker and b.d<=p.d
         and b.d>=date_trunc('month',p.d)-interval 11 month where p.lane='long' group by all""")
    return q("""select count(*) total,countif(held) isolate,countif(not id_ok) id_gap,
        countif(id_ok and not held and good and traded) ibs,
        countif(id_ok and not held and good and traded and flat) neutral,
        countif(id_ok and not held and valid_n=20) cmf,
        countif(id_ok and not held and zero_n>0) window_zero_volume,
        countif(id_ok and not held and updated>d) updated_later,
        (select countif(id_ok and d>=date '2015-12-01' and np>=120 and na>=120 and mn<mx and end_ok=1)
         from months) high_raw_upper_bound from daily""")


def counts(result):
    return dict(zip([k[0] for k in result.description], result.fetchone(), strict=True))


def run():
    volume.require_external_output(OUT)
    check(Path(tempfile.gettempdir()).resolve()==ROOT/".临时计算", "guard")
    with tempfile.TemporaryDirectory(prefix="screen-") as td, duckdb.connect(config={
            "threads":4, "memory_limit":"3GB", "temp_directory":td, "preserve_insertion_order":False}) as db:
        db.execute("set timezone='America/New_York'")
        pins = inputs(db)
        print("verified", len(pins), flush=True)
        cohort(db.execute)
        fin = counts(accounting(db.execute))
        print(fin, flush=True)
        px = counts(market(db.execute))
        print(px, flush=True)
        check(fin["total"]==27698 and px["total"]==2462365, "mass")
        check(db.execute("select count(*),count(distinct (d,sid)) from months").fetchone()==(27698,27698),"long")
        save("新因子历史输入核查",dict(script=sha(Path(__file__)), pins=pins, accounting=fin, prices=px,
             returns_read=False, license_verified=False, point_in_time_verified=False,
             observed=dict(long=166408,short=3589461), periods=dict(long=70,short=1508),
             scope="仅查输入结构。现金字段为现金及现金等价物。ARY 配对仅按同代码、同报告期、同申报日，未证明供应商首次可用。同比前期未验原件与币种。仅使用开发段内申报，不补更早年份。",
             limits="短线单列已识别的非普通股，连续20日按交易日逐日要求有成交，平价日保留。价格高点只计有足够报价的上限，缺 FF3、RF 与零收益过滤核对。未核实可交易性、历史资格、许可和独立性。"))


if __name__ == "__main__":
    run()

