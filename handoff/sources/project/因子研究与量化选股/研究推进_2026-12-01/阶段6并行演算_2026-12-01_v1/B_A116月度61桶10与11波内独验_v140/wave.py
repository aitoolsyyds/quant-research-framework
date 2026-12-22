"""Bind the original monthly monitor and B121 comparator to the exact 10/11 wave."""
from hashlib import sha256
from pathlib import Path
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
PREVIOUS=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_A114月度61桶07与09波内独验_v132')/'wave.py'
INDEX=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/A116月度61桶10与11全16年实际演算放行索引_v1.json')
SHA='5e92bdb1b4e2647998e5813e1751915fbe1b4dbae6dd077b50318e9ba2449e69'


def load_prior():
    raw=PREVIOUS.read_bytes()
    if (len(raw),sha256(raw).hexdigest())!=(2874,'0e57a914792efe6b47bcc6a964b01f1bff1325628b38118b256f7192f3af7f33'):
        raise SystemExit('Exact prior monitor binding changed')
    mod=ModuleType('pinned_b132_bindings')
    mod.__file__=str(PREVIOUS)
    exec(compile(raw,str(PREVIOUS),'exec'),vars(mod))
    mod.HERE=HERE
    return mod


def main():
    prior=load_prior()
    first=prior.load('monitor_wave','monitor_wave.py',prior.MONITOR_PIN,[
        ('A110月度61桶05与06全16年实际演算放行索引_v1.json',INDEX.name,1),
        ('55a28888aa4ead5fca35eb5f72aea2450053bf9ff0c79dbc2d7cdad52afe9c8b',SHA,1),
        ('b654d4bbe0a151256e41fccb43af013d787a77856ae7e4dc8ede2f5496eab73e','572db42ad35d26d0750210caef25e8120dc23807523b45680b579246c851cac2',1),
        ('a110_b05_b06_2010_2025','a116_b10_b11_2010_2025',1),
        ("bytes=15846,sha256=INDEX_SHA","bytes=15083,sha256=INDEX_SHA",1),
        ("pref['bytes']==3145","pref['bytes']==2766",1),
        ('834785','1004304',2),('for b in (5,6)','for b in (10,11)',1),
        ("policy['buckets']==[5,6]","policy['buckets']==[10,11]",1),('B128_','B140_',2),
    ])
    if first.HERE!=HERE or first.A110!=INDEX:
        raise SystemExit('Unexpected monthly output or controller scope')
    if sys.argv[1:]==['--watch',str(INDEX),SHA]:
        return first.main()
    if len(sys.argv)==3 and sys.argv[1]=='--freeze':
        sys.modules['monitor_wave']=first
        freeze=prior.load('b128_frozen_wave_verifier','freeze_wave.py',prior.FREEZE_PIN,[
            ('834785','1004304',1),("CTL.glob('A110*.json')","CTL.glob('A116*.json')",1),('B128_','B140_',1),
        ])
        return freeze.main(int(sys.argv[2]))
    raise SystemExit('Use --watch EXACT_INDEX SHA256 or --freeze EXIT')


if __name__=='__main__':
    raise SystemExit(main())
