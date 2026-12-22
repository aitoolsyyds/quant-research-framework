"""Reconcile Q05 query evidence and exact FINRA rows; never substitute a unit for the underlying."""
from collections import Counter
import csv
from decimal import Decimal
import json
from pathlib import Path

from center import M,O,V,guard,read,check,sha,external_output_lock
from governance import WORK,RULE,PLAN,QDIR,SNAP
from event_history_check import load_index
from event_tape import ROOT,HEAD,URL
from evidence import save_new
from security_sources import RAW,OUT as SECURITY
from daily_tape_identity import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'行情缺行与报送补证'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='核实 Q05 主档首末日和内部缺行在补充切片、交易所目录和成交报送中的状态。',
  范围='两张表四份应有日清单。首末差异扩到主档声明范围内全部未出现的开市日期，不只核一个端点。',
  业务边界='两份切片同源。目录是截面。监管日报不含完整价格。额外符号只供追索，单元与普通股分别留存。',
  输入='Q05 首末日和内部缺行、已保存的 JSON 与 CSV 比对回执、原始键日期索引、两份目录和日报原件。',
  输出='逐证券日缺口、增量数量、同码报送、类别符号线索、来源位置及未解决项。',
  判断规则='原始键不存在，切片行数和日期一一对应，所有数值按十进制比对。报送按同码定位，.U 的 /U 只记另码线索，不作匹配。',
  核验依据='原始三表键位图、Sharadar 补件记录、Nasdaq 目录及 FINRA 日报。',
  修复方法='保留切片与原始包的版本差，另找独立价格及身份依据后才能更正。',
  独立验收='从原始键日期位图重建应有日差集。原日报由 CSV 字段和原字节定位互验，保留物理行号。')
PINS={'stocks_edges':'cbc348805395e959be81995e5901a8646827c6caaa43a5a495083e83ab202a56',
      'stocks_gaps':'a72abb46afd8586ca71e325f7e1eb937356a03ac94f26755caff81cf115c25a6',
      'funds_edges':'304b0924b71e6750ebfdcdcf8e63c9c62b8f8bebeb745833a572d71ac1a4b233',
      'funds_gaps':'7f554c196eb755b0c9688959d8ff0cb97726abad3c73a082549761e3dfb30ee2'}
def run():
    guard(OUT,2<<30)
    masks,days,binding=load_index()
    ordinals={d:i for i,d in enumerate(days)}
    refs={}
    def bind(p):
        refs[str(p)]=sha(p)
        return read(p)
    catalog=bind(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(catalog['path']))==catalog['sha256'],'目录')
    expected={}
    deltas={}
    for group,digest in PINS.items():
        table,kind=group.split('_')
        path=QDIR/('Q05_'+group+'.json')
        record=bind(path)
        check(sha(path)==digest and record['catalog']==catalog['sha256'],'初检绑定')
        wanted={}
        for t,d in record['missing']:wanted.setdefault(t,set()).add(d)
        for t,a,f,b,l in record.get('differences',[]):
            for boundary,other in [(f,a),(b,l)]:
                wanted[t].update(days[ordinals[boundary]:ordinals[other]+1])
        for t,claimed in wanted.items():
            mask=int(masks[table][t],16)
            missing={d for d in claimed if not ((mask>>ordinals[d])&1)}
            prefix='Q05_'+table+('_edge_'+t if kind=='edges' else '')
            orig=QDIR/(prefix+'_query.json')
            item=bind(orig)
            supp=bind(QDIR/(prefix+'_supplement.json'))
            check(item['params']['ticker']==t and item['catalog']==catalog['sha256'] and
                   supp['source']==sha(orig) and not supp['independent_source'] and not supp['published'] and
                   not supp['common_drift'] and supp['params']==dict(item['params'],format='csv'),'切片状态')
            rows=json.loads(orig.read_text(),parse_float=Decimal)['rows']
            bydate={r['date']:r for r in rows}
            check(len(bydate)==len(rows)==item['summary']['api_count'] and all(r['ticker']==t for r in rows),'主键')
            extra={r['date']:r for r in supp['rows']}
            check(set(extra)==set(item['summary']['api_only'])==missing.intersection(bydate) and
                  len(extra)==len(supp['rows']) and set(item['summary']['unresolved'])==missing-set(extra),'未覆盖日期')
            for d,r in extra.items():
                for k in read(SNAP)[table]['fields']:
                    a,b=r[k],bydate[d][k]
                    check((a==b if k in ('ticker','date','lastupdated') else Decimal(a)==Decimal(str(b))),'切片字段 '+k)
                deltas[t,d]=r
            for d in missing:
                check((t,d) not in expected,'重复缺口')
                expected[t,d]=[table,kind,prefix]
    check(len(expected)==16 and len(deltas)==14,'原始清单')
    reg=SECURITY/'规则.json'
    check(sha(reg)=='49257565f06af62112de164042b11e735993640622e708150ec797068f02c50a','证券目录')
    sources=bind(reg)['sources']
    lookup={}
    for name in ('nasdaqlisted.txt','otherlisted.txt'):
        f=RAW/name
        check(sha(f)==sources[name]['sha256'],'证券目录原件')
        refs[str(f)]=sha(f)
        for i,line in enumerate(f.read_text().splitlines(),1):
            parts=line.split('|')
            if parts[0] in {k[0] for k in expected}:
                check(parts[0] not in lookup,'目录重码')
                lookup[parts[0]]=[name,i,parts]
    output=[]
    result=Counter()
    for d in sorted({k[1] for k in expected}):
        f=ROOT/('CNMSshvol'+d.replace('-','')+'.txt')
        meta=bind(f.with_suffix('.json'))
        check(sha(f)==meta['sha256'] and meta['url']==URL+f.name and meta['path']==str(f),'日报原始文件')
        refs[str(f)]=sha(f)
        raw=f.read_bytes().splitlines()
        lines=list(csv.reader(f.read_text().splitlines(),delimiter='|',strict=True))
        check(lines[0]==HEAD and len(raw)==len(lines)==int(lines[-1][0])+2,'日报范围')
        keymap={}
        for i,r in enumerate(lines[1:-1],2):
            check(len(r)==6 and r[0]==d.replace('-','') and r[1] not in keymap and
                  raw[i-1].split(b'|')==[x.encode() for x in r],'原行')
            keymap[r[1]]=[i,r]
        for t,day in sorted(expected):
            if d!=day:continue
            probe=deltas.get((t,d))
            state='MISSING' if probe is None else 'POSITIVE' if Decimal(probe['volume'])>0 else 'ZERO'
            unit=lookup.get(t)
            hints={}
            if t.endswith('.U'):
                check(unit and 'Units' in unit[2][1] and unit[2][3]==t,'单位证券')
                hints={k:keymap.get(k) for k in [t[:-2]+'/U',unit[2][-1]]}
            hit=keymap.get(t)
            if hit:check(Decimal(hit[1][4])>0,'正量报告')
            tag='EXACT' if hit else 'OTHER_UNIT_CODE' if any(hints.values()) else 'NO_HIT'
            result[state+'_'+tag]+=1
            output.append(dict(day=d,ticker=t,origin=expected[t,d],directory=unit,directory_status='OBSERVED' if unit else 'NOT_IN_SNAPSHOT',query_status=state,
                supplement_volume=probe['volume'] if probe else None,reported=hit,unit_hints=hints,matched=tag,eligible=False))
    check(len(output)==len(expected) and all(sha(Path(k))==v for k,v in refs.items()),'分母和证据')
    OUT.mkdir(parents=True,exist_ok=True)
    p=OUT/'逐项回查.json'
    record=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
       raw=binding,refs=refs,days=output,stats=dict(result),eligible=False)
    print(p,save_new(p,record),result)
if __name__=='__main__':
    with external_output_lock(M/'行情缺口报送.lock'):run()
