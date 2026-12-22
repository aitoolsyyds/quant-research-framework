"""Reconcile every original ZIP metric with every Parquet partition and audit typed reads."""
import sys
from pathlib import Path
from collections import Counter
from decimal import Decimal
from center import V,M,read,guard,sha,check,external_output_lock
from governance import WORK,PLAN,RULE,FIELDS
from normalize import connect,quote
from evidence import acquisition,save_new
from quote_check import checked_manifest
from precision_raw import OUT as RAW
from precision_scan import OUT as SCAN,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'字段精度对账'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='明确各字段本快照无损数值读取宽度，防止窄类型和科学计数转换改变值。',
 判断规则='每个表、年、字段逐项比对 ZIP 与标准化分区。由原文最少有效小数位及整数位给出固定点下限。实读全部数字，逐一复核指数形式。',
 独立验收='原包字节解析器与 SQL 分布全项比较，指数数字用 Python Decimal 复核 SQL 固定点结果。另测二进制浮点精确性。',
 输出='逐表逐字段精度、分区对账、整数类型和显示精度偏差、固定点转换失败、科学计数精确对比和浮点风险。',
 容差='表示等值零容差。历史最大宽度仅适用于本快照，未来数据需重新测算。浮点不精确不代表源件错误。',
 完成条件='每一位置均入账，类型可表示性和指数精度均已核对。原文和科学计数表示保留。经济单位和业务依据仍独立验收。')
def refs():
    cfg=read(SCAN/'范围.json')
    scan=read(SCAN/'全字段.json')
    raw=read(RAW/'全表.json')
    params=read(RAW/'绑定.json')
    check(scan['binding']==params['baseline']==sha(SCAN/'范围.json') and raw['binding']==sha(RAW/'绑定.json')
          and cfg['program']==sha(SCRIPT.with_name('precision_scan.py')) and params['program']==sha(SCRIPT.with_name('precision_raw.py'))
          and cfg['fields']==sha(FIELDS) and cfg['inputs']==acquisition()['tables'] and
          set(scan['parts'])==set(raw['files'])==set(cfg['typed']),'bindings')
    return cfg,scan,raw
def total(t,cfg,scan,raw):
    p=SCAN/t/'全表.json'
    q=RAW/(t+'.json')
    a,b=read(p),read(q)
    check(sha(p)==scan['parts'][t] and sha(q)==raw['files'][t] and a['binding']==scan['binding']
         and b['binding']==raw['binding'] and b['zip']==cfg['inputs'][t]['sha256'],'table pointers')
    files=checked_manifest(t,cfg['inputs'])
    check(set(a['parts'])=={year+'.json' for year in b['parts']} and len(files)==len(a['parts']),'partition set')
    aggregate={}
    seen=set()
    for name,h in a['parts'].items():
        idx=p.parent/name
        s=read(idx)
        r=b['parts'][idx.stem]
        check(sha(idx)==h and s['binding']==scan['binding'] and s['digest']==files[s['source']] and
              s['rows']==r['rows'] and list(s['stats'])==list(r['stats'])==[f['name'] for f in cfg['typed'][t]],'scope')
        seen.add(s['source'])
        for c,values in s['stats'].items():
            z=r['stats'][c]
            check(values=={k:v for k,v in z.items() if k not in ('integer_digits','fraction_digits')},t+' '+c+' '+name)
            item=aggregate.setdefault(c,dict(counts=Counter(),scale=Counter(),left=0,right=0))
            item['counts'].update({k:v for k,v in values.items() if k!='scale'})
            item['counts']['positions']+=s['rows']
            item['scale'].update(values['scale'])
            item['left']=max(item['left'],z['integer_digits'])
            item['right']=max(item['right'],z['fraction_digits'])
    check(seen==set(files) and all(f['counts']['positions']==cfg['inputs'][t]['rows'] for f in aggregate.values()),'rows')
    return files,aggregate

def probe(d,t,fields,files,aggregate):
    d.read_parquet(list(files),hive_partitioning=False).create_view('src',replace=True)
    sql={}
    for field in fields:
        c=field['name']
        x=aggregate[c]
        n=x['counts']
        x.update(counts=dict(n),scale=dict(x['scale']),representation='TEXT')
        if field['kind']!='number':continue
        check(n['positions']==sum(x['scale'].values())+n['bad']+n['blank'],'disposition')
        check(x['left']+x['right']<=38,'nonrepresentable '+t+c)
        x['representation']=f"DECIMAL(38,{x['right']})"
        a=quote(c)
        cast=f"try_cast(nullif({a},'') as {x['representation']})"
        sql[c]=f'count({cast})'
        if n['scientific']:
            results=d.sql(f"""select {a},{cast},count(*) from src where contains({a},'e') or contains({a},'E') group by all""").fetchall()
            check(n['scientific']==sum(k for _,_,k in results),'exponent count')
            x['exponent_decimal_difference']=sum(k for s,v,k in results if v!=Decimal(s))
            x['exponent_binary64_difference']=sum(k for s,_,k in results if Decimal.from_float(float(s))!=Decimal(s))
            check(x['exponent_decimal_difference']==0,'exponential drift')
    cols=list(sql)
    for k in range(0,len(cols),12):
        names=cols[k:k+12]
        row=d.sql('select '+','.join(sql[c] for c in names)+' from src').fetchall()[0]
        for c,n in zip(names,row,strict=True):
            x=aggregate[c]
            x['fixed_point_read']=n
            check(n+x['counts']['blank']==x['counts']['positions'],'fixed width conversion '+t+' '+c)
    return aggregate

def controls(d):
    raw=['0.000000000000000000001','-1.30','2.3E-18','1.34e+16','1.34e+18','', '0.0000000000000000000001']
    got=d.execute("select try_cast(nullif(k,'') as decimal(38,21)) from unnest(?::varchar[]) t(k)",[raw]).fetchall()
    check([v[0] for v in got[:4]]==list(map(Decimal,raw[:4])) and got[4:6]==[(None,),(None,)]
       and got[6][0]!=Decimal(raw[6]),'width, missing, precision')
    return len(raw)
def run(tables):
    guard(OUT,4<<30)
    cfg,scan,raw=refs()
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as d:
        binding=save_new(OUT/'绑定.json',dict(program=sha(SCRIPT),policy=POLICY,tests=controls(d),
            snapshot=V,version=RULE,plan=sha(PLAN),scan=sha(SCAN/'全字段.json'),raw=sha(RAW/'全表.json')))
        refs_out={}
        all_counts=Counter()
        for t in tables or sorted(cfg['typed'],key=lambda k:cfg['inputs'][k]['bytes']):
            guard(OUT,2<<30)
            files,agg=total(t,cfg,scan,raw)
            target=OUT/(t+'.json')
            if not target.exists():
                report=probe(d,t,cfg['typed'][t],files,agg)
                check(all(sha(Path(k))==v for k,v in files.items()),'snapshot changed')
                save_new(target,dict(binding=binding,fields=report,parts=len(files)))
            a=read(target)
            check(a['binding']==binding and len(files)==a['parts'] and set(a['fields'])==set(agg),'coverage')
            all_counts.update(parts=len(files),fields=len(agg),rows=cfg['inputs'][t]['rows'])
            for f in cfg['typed'][t]:
                key=f['name']
                entry=a['fields'][key]
                check(all(entry[k]==agg[key][k] for k in ('counts','left','right','scale')),'cached profile')
                all_counts.update(entry['counts'])
                if f['kind']=='number':
                    all_counts.update(numeric=1,numeric_positions=entry['counts']['positions'],readable=entry['fixed_point_read'],
                         numeric_empty=entry['counts']['blank'],exponent_float_drift=entry.get('exponent_binary64_difference',0),
                         exponent_fixed_drift=entry.get('exponent_decimal_difference',0),
                         integer_drift=entry['counts']['nonintegral'] if f['sql'].startswith('INTEGER') else 0)
            refs_out[t]=sha(target)
            print(t,len(files),len(agg),flush=True)
    if not tables:
        check(all_counts['positions']==cfg['expected'] and all_counts['numeric_positions']==all_counts['readable']+all_counts['numeric_empty'],'scope')
        print(dict(all_counts))
        print(save_new(OUT/'对账.json',dict(binding=binding,fields=refs_out,counts=dict(all_counts),eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'精度对账.lock'):run(sys.argv[1:])
