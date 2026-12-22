"""Check the full predeclared reverse-day 13F cohort before resuming the regular download."""
import argparse
from pathlib import Path
import time
from urllib.error import URLError

from center import M,V,guard,read,check,sha,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from form13_direct import OUT as DIRECT,RAW,raw_path,inspect,fetch
from form13_chronology import OUT as CH,document,index,GUIDE
from form13_order_receipts import review
from form13_positions import source,verify_file
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构时序隔离补证'/sha(SCRIPT)[:16]
POLICY=dict(GUIDE,目标='按全量时序索引预先取证并隔离接收日晚于登记日的持仓申报，保留原始失败。',
 失败恢复='无网络参数只查本地。逐件复用校验完整的原件，取件错误立即停下报告。逐件回执只存 DATE_REVIEW，不替换已有失败或正常结果。',
 判断规则='逐份复现原日期顺序异常。对照申报头、附件与两条解析路径。金额不符与行数不符单独叠加，不用时点异常覆盖。',
 完成条件='全部逆序申报有双路及原件证据，均不具备使用资格。')

def run(download):
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    review(False)
    with connect() as d:
        binding,cases,counts=index(d)
    manifest=sha(DIRECT/'申报目标.json')
    key=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,
        cohort=binding,manifest=manifest,policy=POLICY,cases=cases))
    records={}
    for row in cases:
        code=row['cik']+'-'+row['accession']
        path=raw_path(row)
        if not path.exists() and download:
            guard(path,4<<30)
            check(row['owners']==1 and not source(row).exists() and not path.with_suffix('.txt.json').exists()
                and not path.with_suffix('.part').exists(),'ownership or incomplete source')
            time.sleep(.75)
            try:
                fetch(str(path.relative_to(RAW)))
            except (TimeoutError,URLError,ConnectionError,ValueError) as e:
                save_new(OUT/(code+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),rule=key,
                     error=type(e).__name__,http=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        if not path.exists():
            continue
        proof=document(row)
        check(proof['delta_days']>0 and not proof['eligible'] and proof['result']['status']=='DATE_REVIEW','date evidence')
        try:
            inspect(row,path)
        except ValueError as e:
            check(str(e)=='SEC acceptance','additional failure')
        else:
            raise ValueError('unexpected acceptance')
        saved=CH/(code+'.json')
        if download:
            save_new(saved,dict(rule=binding,job=row,record=proof))
        check(read(saved)==dict(rule=binding,job=row,record=proof),'chronology')
        receipt=source(row)
        if not receipt.exists() and download:
            check(not list(DIRECT.glob(code+'-failed-*.json')),'run original failure review first')
            save_new(receipt,dict(manifest=manifest,job=row,result=proof['result'],chronology=sha(saved),
               program=sha(SCRIPT),binding=key,eligible=False,usage_approved=False,quarantined=True))
        item=read(receipt)
        check(item['eligible'] is False and item['usage_approved'] is False and item['chronology']==sha(saved) and
              verify_file(row,manifest)==proof['result'],'date receipt')
        if item.get('quarantined'):
            check(item['binding']==key and item['program']==sha(SCRIPT),'producer')
        details=proof['result']['facts']
        records[code]=dict(chronology=sha(saved),receipt=sha(receipt),days=proof['delta_days'],
              amount_difference=details['actual_value']-details['stated_value'],
              count_difference=details['actual_rows']-details['stated_rows'],eligible=False)
    if len(records)==len(cases):
        print(save_new(OUT/'时序隔离回查.json',dict(binding=key,records=records,eligible=False)),len(records),
              sum(bool(t['amount_difference']) for t in records.values()),sum(bool(t['count_difference']) for t in records.values()))
    else:
        print('inspected',len(records),'of',len(cases))
        check(not download,'incomplete exception review')

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'机构持仓取证.lock'),external_output_lock(M/'机构时序复核.lock'):
        run(p.parse_args().fetch)
