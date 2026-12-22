"""Cross-check every filing whose declared and physical document counts differ."""
import time,argparse
from collections import Counter
from pathlib import Path
from center import M,V,guard,read,sha,external_output_lock,check,now
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_shift_sources import RAW,path
from filing_revision_replay import SOURCE,OUT as QA,SCOPE,POLICY as BASE
from filing_history import fetch
from filing_directory_match import compare
SCRIPT=Path(__file__)
OUT=WORK/'全组原件封装计数差异'/sha(SCRIPT)[:16]
SCHEDULE=OUT/'申报目录范围.json'
MASTER=SOURCE/'复查-421.json'
PROOF=QA/'复核-421.json'
POLICY=dict(BASE,目标='逐一反查附件声明和实际封装数量不同的所有 SEC 目录及列示文件，查明遗漏与额外文件。',
 范围='421 份中 153 份数量不同的申报。目录头、主件、各文件序号名称和类别、生成报表和额外文件、接收时刻独立登记。',
 判断规则='按原序号对应，目录页、完整提交包和报表文件列表的范围不同。保留无法解释的差异，不将单纯计数差认定丢失。',
 独立验收='按独立的目录 HTML 解析、实际正文和附件名称集合复核。单独记录文档状态和金额，均不自动授予使用资格。')
def run(limit):
    guard(OUT,5<<30)
    check(sha(PROOF)=='8a49154077d2f26d75cc8a73c16d2d2e47ac3270f92a739a4871ac0ee8dae726'
        and read(PROOF)['source']==sha(MASTER) and sha(SCOPE)=='e6852d643859025f25e300f2ed99f8086fb88c1c60355e82ba52a432ef97db84','来源')
    cfg=read(SCOPE);tasks={};headers={}
    for k,h in read(MASTER)['files'].items():
        f=SOURCE/(k+'.json')
        check(sha(f)==h,'复核原件')
        data=read(f)['detail']
        if 'documents' in data['flags']:
            tasks[k]=str(path(cfg['tasks'][k]).with_name(k+'-index.htm'))
            headers[k]=data['header']
    check(len(tasks)==153,'目录数')
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCHEDULE,dict(plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(PROOF),program=sha(SCRIPT),tasks=tasks,eligible=False))
    new=0;out={};counts=Counter()
    for k,s in sorted(tasks.items()):
        p=Path(s)
        if not p.is_file():
            if new>=limit:continue
            check(not p.with_suffix('.htm.json').exists() and not p.with_suffix('.part').exists(),'中断件')
            check(not list(OUT.glob(k+'-失败*')),'先复核失败 '+k)
            new+=1
            time.sleep(.65)
        try:
            digest=fetch(str(p.relative_to(RAW)))[0]['sha256']
        except Exception as e:
            save_new(OUT/(k+'-失败-'+str(time.time_ns())+'.json'),dict(at=now(),source=binding,code=getattr(e,'code',None),
              reason=type(e).__name__,delay=getattr(e,'headers',{}).get('Retry-After')))
            raise
        try:
            rec=compare(k,p,headers[k])
            check(rec['page']==digest,'页面')
        except (ValueError,IndexError,TypeError) as e:
            rec=dict(state='PARSE_REVIEW',reason=str(e)[:100],page=digest)
        out[k]=rec;counts[rec['state']]+=1
        if len(out)%20==0:print(len(out),counts,flush=True)
    obj=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=binding,files=out,counts=dict(counts),
      pending=sorted(set(tasks)-out.keys()),eligible=False,corrected=0)
    dest=OUT/('目录-'+str(len(out))+'.json')
    print(dest,save_new(dest,obj),counts,len(obj['pending']))
    check(read(dest)==obj,'回读')
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--fetch-limit',type=int,default=0)
    n=cli.parse_args().fetch_limit;check(0<=n<=153,'数量')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
