"""Bind the frozen B140/B121 monitor to the adopted A122 12/13 wave."""
from hashlib import sha256
from pathlib import Path
from types import ModuleType

HERE=Path(__file__).resolve().parent
PREVIOUS=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/B_A116月度61桶10与11波内独验_v140/wave.py')

def main():
    raw=PREVIOUS.read_bytes()
    if (len(raw),sha256(raw).hexdigest())!=(2525,'f26c3c601f76c5b322bbf443927aaa86be0bc687c94ec60c6fbe6c905d786d33'):
        raise SystemExit('Prior monthly monitor binding changed')
    source=raw.decode()
    replacements=(
        ('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/A116月度61桶10与11全16年实际演算放行索引_v1.json','/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01/A122月度61桶12与13全16年实际演算放行索引_v1.json',1),
        ('5e92bdb1b4e2647998e5813e1751915fbe1b4dbae6dd077b50318e9ba2449e69','9b56b3db25a1affbe4578fcc2875164c243d34dd1a085d37ca8c4921f0ddd8cf',1),
        ('572db42ad35d26d0750210caef25e8120dc23807523b45680b579246c851cac2','31300fb42365b05830d6634d586e318097e9885d8993ebb1a9d1c9c25ef3a576',1),
        ('a116_b10_b11_2010_2025','a122_b12_b13_2010_2025',1),
        ('bytes=15083,sha256=INDEX_SHA','bytes=15082,sha256=INDEX_SHA',1),
        ('1004304','811849',2),('for b in (10,11)','for b in (12,13)',1),
        ("policy['buckets']==[10,11]","policy['buckets']==[12,13]",1),
        ("'A116*.json'","'A122*.json'",1),("'B140_'","'B147_'",2),
    )
    for before,after,n in replacements:
        if source.count(before)!=n:
            raise SystemExit('Exact 12/13 monitor input anchor missing: '+before)
        source=source.replace(before,after)
    module=ModuleType('pinned_b140_monitor')
    module.__file__=str(HERE/'wave.py')
    exec(compile(source,str(PREVIOUS)+':B147_SCOPE_BINDING','exec'),vars(module))
    return module.main()

if __name__=='__main__':
    raise SystemExit(main())
