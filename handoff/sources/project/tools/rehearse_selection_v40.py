"""Synthetic rehearsal of the registered test and local display boundaries. No label loader."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import numpy as np

TOOLS = Path(__file__).resolve().parent
PORTAL = TOOLS.parent/'05_数据与运行支撑/Investment_OS_2.0'
sys.path[:0]=[str(TOOLS),str(PORTAL)]
from selection_increment_v40 import OUT, require, sha, volume

REG=volume.ROOT/'金融数据中心/00_执行管理/V3.1独立收益标签/五榜预注册-r1'
NAMES=['momentum_12_1','gross_profit_assets','equal_weight','roc10_trend','roc10_reversal']


def registration():
    task=TOOLS/'金融数据中心/V4.0任务.json'
    require(sha(task)=='a8fb72c398ce9294b27a70d26924d55fc3a1ed44ec21255d2bacd0fb82a5d0b6','version')
    manifest=json.loads(task.read_bytes())
    pin=REG/'预注册回执.json'
    spec=REG/'五榜验证规则.json'
    require(sha(pin)==manifest['registration'],'registration')
    require(sha(spec)==json.loads(pin.read_bytes())['files'][spec.name],'rule drift')
    rule=json.loads(spec.read_bytes())
    require([m['variant'] for m in rule['methods']]==NAMES and all(m['primary']==1 for m in rule['methods']), 'family')
    stat=rule['statistics']
    require(stat['family']==5 and stat['correction']=='Bonferroni' and
            stat['threshold']==stat['alpha_family']/5==.01 and stat['seed']==3161201
            and stat['repetitions']==19999, 'statistics')
    return stat, sha(spec)


def excess(pool, ranks):
    prices=np.asarray(pool,dtype=float)
    require(prices.ndim==2 and np.isfinite(prices).all() and (prices>=-1).all(), 'incomplete returns')
    n=prices.shape[1]
    require(n>=20 and ranks.ndim==3 and ranks.shape[1:]==prices.shape and
            np.all(np.sort(ranks,axis=2)==np.arange(1,n+1)), 'incomplete ranks')
    return ((prices*(ranks<=20)).sum(axis=2)/20-prices.mean(axis=1)).T


def bootstrap(x, length, stat):
    # Same sequence of sampled periods for every hypothesis on a given line.
    n,m=x.shape
    require((n,m,length) in ((24,3,3),(504,2,20)) and np.isfinite(x).all(),'forward fixture')
    mu=x.mean(axis=0)
    centered=x-mu
    rng=np.random.Generator(np.random.PCG64(stat['seed']))
    draws=stat['repetitions']
    right=np.zeros(m,dtype=int)
    for i in range(0,draws,128):
        starts=rng.integers(0,n,size=(min(128,draws-i),(n+length-1)//length))
        ix=((starts[:,:,None]+np.arange(length))%n).reshape(len(starts),-1)[:,:n]
        sampled=centered[ix].mean(axis=1)
        if i==0:
            slow=[(start+offset)%n for start in starts[0] for offset in range(length)][:n]
            np.testing.assert_array_equal(ix[0],slow)
            np.testing.assert_allclose(sampled[0],centered[slow].mean(axis=0),atol=1e-14)
        right+=(sampled>=mu).sum(axis=0)
    return (1+right)/(draws+1)


def criteria(x, p):
    return (x.mean(axis=0)>0) & ((x>0).mean(axis=0)>.5) & (x[:len(x)//2].mean(axis=0)>0) & (
        x[len(x)//2:].mean(axis=0)>0) & (p<=.01)


def must_reject(action):
    try:
        action()
    except ValueError:
        return
    raise AssertionError('bad fixture accepted')


def synthetic(stat):
    for n,m,length in [(24,3,3),(504,2,20)]:
        ranks=np.tile(np.arange(1,41),(m,n,1))
        ranks[1]=ranks[1,:,::-1].copy()
        if m==3:
            ranks[2]=np.roll(ranks[0],10,axis=1)
        prices=np.zeros((n,40))
        prices[:,:20]=1/32
        x=excess(prices,ranks)
        p=bootstrap(x,length,stat)
        np.testing.assert_array_equal(p,[.00005,1.,1.][:m])
        np.testing.assert_array_equal(criteria(x,p),[True,False,False][:m])
        must_reject(lambda:bootstrap(x[:-1],length,stat))
        bad=ranks.copy()
        bad[0,1,1]=1
        must_reject(lambda:excess(prices,bad))
        must_reject(lambda:excess(prices[:,:19],ranks[:,:,:19]))
        prices[-1,-1]=np.nan
        must_reject(lambda:excess(prices,ranks))
    # Exactly half positive, second-half reversal, equality and just above the p cutoff.
    x=np.array([[1,1,1,1],[0,1,1,1],[1,1,1,1],[0,-1,1,1]],float)
    np.testing.assert_array_equal(criteria(x,np.array([.001,.001,.01,.01005])),[False,False,True,False])


def isolation():
    from domains.portal import diagnostic,desk
    history=diagnostic.summary()
    require([r['periods'] for r in history['rows']]==[70,70,70,1508,1508],'history')
    sentinel='INTERNAL_C_ONLY'
    row=dict(name='example',code='X',status='N',reason='example',vol=1,move=1,gp=1,score=1,
             event='',change='',risk='',riskDay='',history=sentinel,recommendation=sentinel)
    packet={'boards':[dict(day='synthetic',ranked=21,rows=[dict(row,rank=i,id=i) for i in range(1,22)],
                          diagnostics=sentinel) for _ in NAMES],'orders':sentinel}
    view=desk.selection(packet)
    require(sentinel not in json.dumps(view) and len(view['boards'])==5 and all(
        [r['rank'] for r in b['rows']]==list(range(1,21)) for b in view['boards']), 'display')
    packet['boards'][0]['rows'][1]['id']=1
    must_reject(lambda:desk.selection(packet))
    must_reject(lambda:desk.selection({'boards':[]}))
    try:
        desk.selection(history)
    except (KeyError,ValueError):
        pass
    else:
        raise AssertionError('diagnostic treated as a customer board')
    root=PORTAL/'apps/web/research'
    tests=['selection.test.cjs','customer.test.cjs']
    proc=subprocess.run(['node','--test','--test-reporter=tap',*tests],cwd=root,check=True,capture_output=True,text=True)
    require({'# tests 4','# pass 4','# fail 0','# skipped 0','# cancelled 0'} <= set(proc.stdout.splitlines()),'frontend')
    return dict(admin_revision=history['revision'],customer='synthetic projected fields only',node_tests=4,
                pins={x.name:sha(x) for x in [root/'selection.js',root/'customer.js',Path(desk.__file__),
                    Path(diagnostic.__file__),root/'page-help.js',*[root/test for test in tests]]})


if __name__=='__main__':
    volume.require_external_output(OUT)
    require(Path(tempfile.gettempdir()).is_relative_to(volume.ROOT),'T7 required')
    stat,pin=registration()
    synthetic(stat)
    result=dict(grade='C',formal=False,scope='五项预注册规则演练，仅合成数据及开发期管理摘要，不读取独立段，不签发预测、交易或发布资格。',
                source=sha(Path(__file__)),rule_sha256=pin,statistics=stat,portal=isolation(),
                windows={'monthly':24,'daily':504},independent_validated=False,release=False,
                limitations='仅验证统计和展示程序。历史接触、A级输入、真实总回报、执行成本、许可、授权另核。')
    raw=json.dumps(result,ensure_ascii=False,indent=1,sort_keys=True).encode()
    digest=hashlib.sha256(raw).hexdigest()
    out=OUT/('独立验证与展示演练-'+digest[:12]+'.json')
    if not out.exists():
        with out.open('xb') as f:
            f.write(raw)
    require(sha(out)==digest,'readback')
    print(out,digest)

