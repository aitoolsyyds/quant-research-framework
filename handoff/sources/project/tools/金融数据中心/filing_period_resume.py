"""Resume the same period index while isolating a source member whose embedded CIK is absent."""
import json,zipfile
from pathlib import Path
from collections import Counter
from center import guard,M,V,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from filing_period_index import SCRIPT as BUILD,OUT as ROOT,SCOPE,scope,source,produce,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'财务期末索引缺证分流'/sha(SCRIPT)[:16]
REPORT=OUT/'完整分区.json'
POLICY=dict(BASE,异常分类='缺成员、缺内嵌CIK、无匹配事实分别处理。缺CIK单独保留原始文件、申报和受影响行，不推断身份。',
 失败恢复='冻结范围逐项验证。已完整写入的批次复用，未完成批次隔离缺证主体后继续。外部引用仍以原件为准。')
def run():
    guard(OUT,3<<30)
    check(sha(BUILD)=='7bc3b489dc3543e5555a0c91d9f1e9fcd1f41fadcfb04397ac808d74fa3e383b' and
       sha(SCOPE)=='24590ad4be0a7bea16f3149aa18b21cbddd6ba74a8d4715f76adbc8e3ce015bb','索引程序')
    with connect() as db,zipfile.ZipFile(source) as z:
        cfg,targets=scope(db)
        check(cfg==read(SCOPE),'原范围')
        cid='0001790169'
        name='CIK'+cid+'.json'
        member=json.loads(z.read(name))
        check('cik' not in member and z.getinfo(name).CRC==2189348802,'缺失证据已变')
        n=db.execute('select count(*) from amounts where cik=? and num_line is not null',[cid]).fetchone()[0]
        excluded={cid:dict(file=name,crc=z.getinfo(name).CRC,reason='MISSING_EMBEDDED_CIK',accessions=sorted(targets[cid]),affected=n)}
        check(n==106 and len(targets[cid])==16,'缺口')
        OUT.mkdir(exist_ok=True,parents=True)
        bound=save_new(OUT/'隔离.json',dict(program=sha(SCRIPT),source=sha(SCOPE),excluded=excluded,eligible=False))
        parts={};tot=Counter()
        for i,g in cfg['groups'].items():
            reduced=[c for c in g if c not in excluded]
            normal=len(reduced)==len(g)
            folder=(ROOT if normal else OUT)/i
            rec=produce(db,z,folder,reduced,targets,sha(SCOPE) if normal else bound)
            parts[str(folder/'回读.json')]=sha(folder/'回读.json')
            tot.update(rows=rec['rows'],members=len(g),missing=sum(v is None for v in rec['members'].values()),
                unconfirmed=len(g)-len(reduced),active=sum(v[2] for v in rec['members'].values() if v))
            print(i,rec['rows'],dict(tot),flush=True)
        check(sha(source)==cfg['archive'] and tot['members']==cfg['counts'][-1],'来源')
        print(save_new(REPORT,dict(binding=sha(SCOPE),program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),
            version=RULE,snapshot=V,excluded=excluded,exception=bound,parts=parts,totals=dict(tot),eligible=False)))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
