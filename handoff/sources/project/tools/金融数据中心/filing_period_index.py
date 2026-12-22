"""Locate actual SEC fact periods behind every uniquely selected balance-sheet item and its companion flow tags."""
import argparse,csv,hashlib,json,os,tempfile,zipfile
from pathlib import Path
from collections import defaultdict,Counter
from decimal import Decimal
from center import guard,M,V,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from vintages import source,digest
from filing_overlap import REPORT as Z,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'财务原始期末与流量定位'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'分区.json'
BAL=['Assets','Liabilities','StockholdersEquity','EquityAttributableToOwnersOfParent']
FLOW=['GrossProfit','Revenue','Revenues','SalesRevenueNet','SalesRevenueGoodsNet','SalesRevenueServicesNet',
  'RevenueFromContractWithCustomerExcludingAssessedTax','RevenueFromContractWithCustomerIncludingAssessedTax',
  'CostOfRevenue','CostOfSales','CostOfGoodsSold','CostOfGoodsAndServicesSold']
COLS=['cik','acc','taxonomy_ns','tag','unit','position_idx','start_day','end_day','filed_day','form_name','raw_value']
POLICY=dict(BASE,目标='查实际财务报告期和金额，分开 SEC 季包日期、原始申报、公司事实和供应商归属日期。',
 范围='全部金额分区中存在单一可定位季包资产负债项目的申报号和候选注册号，含金额空白、币种不同、主体或期间有争议的项目。完整索引同一申报的余额、毛利及相关收入成本标签，范围外不判定。',
 判断规则='原始包按CIK和申报号筛选；保留所有单位、期间、原始精度、同名标签及重复。无成员和未收录申报分开。不能以同源副本确认独立正确。',
 独立验收='完整清单、ZIP摘要、成员CRC及原始行号核对。跨分区逐键确认未丢失，逐申报跟踪起止日和期限。无事实或无历史单位证据保持未核。',
 失败恢复='以注册号分16批。只复用来源、程序与文件摘要全部一致的已提交目录。未提交临时批次保留隔离，不写正式库。')
def scope(db):
    check(sha(Z)=='59e696ee4d6889a6a16b0e75d2e5e2c636d9442a91182142bdfd3d157736103d' and
          digest(source)=='5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e','来源')
    z=read(Z)
    check(z['plan']==sha(PLAN) and all(sha(Path(f))==h for f,h in z['parts'].items()),'上游')
    db.read_parquet(list(z['parts']),hive_partitioning=False).create_view('amounts')
    targets=defaultdict(set)
    for c,a in db.execute('select distinct cik,possible_id from amounts where num_line is not null order by 1,2').fetchall():
        targets[c].add(a)
    counts=db.execute('select count(*),count(distinct (pack,num_line)),count(distinct possible_id),count(distinct cik) from amounts where num_line is not null').fetchone()
    check(counts==(1737341,769224,281324,10293) and len(targets)==counts[-1],'冻结分母')
    groups={f'{i:02d}':[] for i in range(16)}
    for c in targets:groups[f'{int(c)%16:02d}'].append(c)
    signature=hashlib.sha256(json.dumps({c:sorted(a) for c,a in targets.items()},sort_keys=True).encode()).hexdigest()
    return dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,source=sha(Z),
       archive=sha(source),signature=signature,counts=list(counts),groups=groups,tags=BAL+FLOW,columns=COLS,eligible=False),targets
def produce(db,z,folder,group,targets,binding):
    guard(folder,3<<30)
    if folder.exists():
        rec=read(folder/'回读.json')
        check(rec['binding']==binding and rec['members'].keys()==set(group) and sha(folder/'定位.parquet')==rec['file'],'续作')
        return rec
    members={};n=0;tag_counts=Counter()
    with tempfile.TemporaryDirectory(dir=OUT,prefix='processing-') as stage:
        temp=Path(stage);dest=temp/'part'
        dest.mkdir()
        csvfile=temp/'batch.csv'
        with csvfile.open('w',encoding='utf8',newline='') as f:
            writer=csv.writer(f);writer.writerow(COLS)
            for cik in group:
                name='CIK'+cik+'.json'
                if name not in z.NameToInfo:
                    members[cik]=None
                    continue
                data=json.loads(z.read(name),parse_float=Decimal)
                check(int(data['cik'])==int(cik),'成员')
                hits=set();start=n
                for ns in ['us-gaap','ifrs-full']:
                    m=data['facts'].get(ns,{})
                    for tag in BAL+FLOW:
                        for unit,vals in m.get(tag,{}).get('units',{}).items():
                            for j,v in enumerate(vals):
                                acc=v['accn']
                                if acc not in targets[cik]:continue
                                check(v.get('val') is not None and Decimal(v['val']).is_finite(),'非数值')
                                writer.writerow([cik,acc,ns,tag,unit,j,v.get('start',''),v['end'],v['filed'],v['form'],str(v['val'])])
                                n+=1;hits.add(acc);tag_counts[tag]+=1
                members[cik]=[z.getinfo(name).CRC,n-start,len(hits)]
            f.flush();os.fsync(f.fileno())
        pack=dest/'定位.parquet'
        check("'" not in str(pack),'输出')
        db.execute(f"""copy (select * from read_csv(?,header=true,all_varchar=true))
          to '{pack}' (format parquet,compression zstd)""",[str(csvfile)]).fetchall()
        check([c[0] for c in db.execute('describe select * from read_parquet(?)',[str(pack)]).fetchall()]==COLS,'表头')
        check(db.execute("""select count(*),count(distinct (cik,taxonomy_ns,tag,unit,position_idx)),countif(raw_value is null)
                   from read_parquet(?)""",[str(pack)]).fetchone()==(n,n,0),'定位键')
        rec=dict(binding=binding,members=members,file=sha(pack),tags=dict(tag_counts),rows=n)
        save_new(dest/'回读.json',rec)
        guard(OUT,3<<30)
        os.rename(dest,folder)
    return rec
def run(limit):
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,zipfile.ZipFile(source) as z:
        cfg,targets=scope(db)
        binding=save_new(SCOPE,cfg)
        parts={};tot=Counter()
        for i,g in cfg['groups'].items():
            folder=OUT/i
            rec=produce(db,z,folder,g,targets,binding)
            parts[i]=sha(folder/'回读.json')
            tot.update(rows=rec['rows'],members=len(g),missing=sum(v is None for v in rec['members'].values()),
                active=sum(v[2] for v in rec['members'].values() if v))
            print(i,rec['rows'],dict(tot),flush=True)
            if len(parts)==limit and limit<len(cfg['groups']):return
        check(sha(source)==cfg['archive'] and tot['members']==cfg['counts'][-1],'版本漂移')
        print(save_new(REPORT,dict(binding=binding,parts=parts,totals=dict(tot),eligible=False)))
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--limit',type=int,default=16)
    n=p.parse_args().limit
    check(1<=n<=16,'批次')
    with external_output_lock(M/'中心.lock'):run(n)
