"""Freeze small candidate payloads and references to the immutable original evidence."""
from pathlib import Path
import tempfile,shutil
from center import O,ROOT,V,read,check,guard,sha
from evidence import save_new
from governance import SNAP,WORK,RULE,PLAN
from offline_rebuild import assert_offline
from offline_identity import BASE
from offline_identity_check import PROOF as IDENTITY
from rebuild_deltas import HIDE
from quality import Q,old

SCRIPT=Path(__file__)
PACK=BASE/('更正离线输入-'+sha(SCRIPT)[:16])
MANIFEST=PACK/'清单.json'
def collect():
    payload={};raw={}
    def add(name,p,h):
        check(p.is_file() and sha(p)==h and name not in payload,'来源 '+name)
        payload[name]=dict(path=str(p),digest=h)
        if p.suffix=='.json':return read(p)
    def link(p,h):
        p=p.resolve()
        check(p.is_relative_to(ROOT) and p.is_file() and sha(p)==h and raw.get(str(p),h)==h,'原件 '+p.name)
        raw[str(p)]=h
    def sec(rec):
        base='https://www.sec.gov/Archives/edgar/data/'
        check(rec['url'].startswith(base),'SEC')
        link(O/'01_原始数据源/SEC/原始申报文件'/rec['url'][len(base):],rec['sha256'])
    bal=add('balance.json',Q/'Q21_balance_overlay.json','51734476b22ba994545f00caa2d943b8ce73adb16d0338488e00a066579718e2')
    v=add('vintages.json',Q/'Q13_vintages.json',bal['source'])
    check(not bal['published'] and len(v['rows'])==132,'财报范围')
    for path,h in bal['files'].items():add(Path(path).name,Path(path),h)
    for k,r in v['documents'].items():
        f=old/'originals'/(k+'.html')
        if not f.exists():f=ROOT/'因子历史库/公共输入/财报/差异更正-v1'/(k+'.html')
        link(f,r['source_sha256'])
    sec(bal['amendment'])
    events=add('events.json',WORK/'公司事件更正影响/46b57d111f6f20cb/更正影响.json','c736c7dc76d9bb67c648bbd768dd91b6276d934a5906b5e7860c4edef5bcab27')
    for k,h in events['patches'].items():
        e=add(k+'.json',Q/'corrections/events/46b57d111f6f20cb'/(k+'.json'),h)
        check(not e['published'] and not e['eligible'],'事件状态')
        link(Path(e['raw_path']),e['filing']['sha256'])
    quote=add('quote.json',Q/'Q21_symbol_changes.json','5a834ed840fc3300f41ed27ddac13b85cdca1fa75e3f8d7bd3d0fe5b7e3af5b6')
    patch=add('price.json',Path(quote['overlay']),quote['sha256']);sec(patch['evidence'])
    check({p.name for p in (Q/'corrections').rglob('*.json')}=={k+'.json' for k in events['patches']}|{Path(quote['overlay']).name},'更正目录范围变化')
    ad=add('adtx.json',WORK/'财报修正隔离层/4782df28b33f5fde/ADTX.json','3f6e4cbb4881ea1077219e4b43230e1c1558c86c9c328644c71b56e5b3d8fb50')
    link(Path(ad['primary']),ad['primary_hash'])
    extra=add('proposal.json',WORK/'原始金额及会计主体复核/05374da640e7bb7c/隔离更正.json','c1fdccab4dfd244fa21ef6d4004b90d6c23feac7e25f9bb71b24de1a0ccfabb6')
    for a in extra['docs'].values():link(Path(a['source']['path']),a['source']['digest'])
    family=WORK/'交易代码生效日更正层/8abe02e125878286'
    sym=add('notices.json',family/'边界复核.json','629e4e7c6e98c3387af05d75de0aca1c85afe0c479e62392ed3582601f367ef0')
    for n,h in sym['refs'].items():add(n,family/n,h)
    for x in read(family/'更正.json').values():
        ref=x['document']['original'];link(Path(ref['path']),ref['sha256'])
    from filing_usage_overlay import PROOF,DOCS
    a=add('interpretations.json',PROOF,'f1a08d13882a5f1e256c6b92e89b11303aa1dfc13d47bbb8ba67d966ee516547')
    for x in a['interpretations']:
        ref=read(DOCS/(x['filing']+'.json'))['raw']['receipt'];link(Path(ref['path']),x['origin'])
    check(sha(IDENTITY)=='5fc132aff25f0b88e816b69c7ae68bafb9e20fb35e2a1129556ac20f209d648b','身份复验')
    return dict(program=sha(SCRIPT),launcher=sha(SCRIPT.with_name('rebuild_deltas.py')),snapshot=V,version=RULE,
        plan=sha(PLAN),identity=sha(IDENTITY),inventory=sha(SNAP),payload=payload,raw=raw,
        denied=list(map(str,HIDE)),network='DENIED',eligible=False,applied=0)
def run():
    assert_offline();guard(PACK,3<<30);cfg=collect()
    if not PACK.exists():
        with tempfile.TemporaryDirectory(dir=BASE) as tmp:
            folder=Path(tmp)
            for name,r in cfg['payload'].items():
                p=folder/name
                check(p.parent==folder,'路径')
                shutil.copyfile(r['path'],p)
                check(sha(p)==r['digest'],'内容')
            save_new(folder/'清单.json',cfg);guard(PACK);folder.rename(PACK)
    check(read(MANIFEST)==cfg and all(sha(PACK/n)==r['digest'] for n,r in cfg['payload'].items()),'离线包')
    print(sha(MANIFEST),len(cfg['payload']),len(cfg['raw']),flush=True)
if __name__=='__main__':run()
