"""Raw ZIP observation index for historical event checks. Calendar only encodes positions."""
from pathlib import Path
import csv,gzip
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new,acquisition
from session_replay import bitmap,CAL,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'历史事件报价定位'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='从三张压缩包全部原始记录重建交易日期位图，供交易所窗口与缺行追溯。无需逐个事件再次扫描原包。',
    判断规则='原始证券代码和实际出现的日期为唯一观察键。索引日期只作无损定位，不解释为实际应该上市或交易。',
    输出='各表压缩包摘要、逐年计数与按代码位图。位数总和须等于原包总行数，所有键唯一。',
    独立验收='用分区实际记录及独立交易所、监管报送和 Kibot 原件回查目标日期，比对日期及相邻记录。')
def run():
    guard(OUT,3<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    proof=acquisition()['tables']
    check(read(CAL.with_name('calendar_provenance.json'))['sha256']==sha(CAL),'日期')
    with gzip.open(CAL,'rt') as stream:
        days=[r['session_date'] for r in csv.DictReader(stream)]
    check(days==sorted(set(days)),'顺序')
    index={d.encode():(i//8,1<<(i%8),d[:4]) for i,d in enumerate(days)}
    cfg=dict(script=sha(SCRIPT),base=sha(SCRIPT.with_name('session_replay.py')),snapshot=V,version=RULE,plan=sha(PLAN),policy=POLICY,
             calendar=sha(CAL),days=days,sources={t:proof[t]['sha256'] for t in ('stocks','funds','daily')})
    binding=save_new(OUT/'范围.json',cfg)
    parts={}
    for t in cfg['sources']:
        file=OUT/(t+'.json')
        if not file.exists():
            values,years=bitmap(t,proof,index)
            save_new(file,dict(binding=binding,table=t,years=years,by_ticker={k:format(v,'x') for k,v in values.items()},eligible=False))
        data=read(file)
        rows=sum(int(v,16).bit_count() for v in data['by_ticker'].values())
        check(data['binding']==binding and data['table']==t and sum(data['years'].values())==rows==proof[t]['rows'],'记录数')
        parts[t]=sha(file)
        print(t,len(data['by_ticker']),rows,parts[t],flush=True)
    f=OUT/'原始观察.json'
    print(f,save_new(f,dict(binding=binding,parts=parts,eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'原始报价日期复核.lock'):run()
