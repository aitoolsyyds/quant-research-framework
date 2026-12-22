"""Bundle approved aggregate diagnostics and invented sample IDs, no stock rows."""
import json,portal
from demo import example,RULES
from pathlib import Path
from journal import history
data={'/refresh':portal.Reader().refresh('offline_export'),'/history':portal.public_history()}
assert data['/refresh']['status']=='verified'
data['/refresh'].pop('reports',None)
data['/refresh'].pop('archive_checks',None)
for name in RULES:
    for case in ('normal','risk_gap','missing','empty','withdraw','changed','expired','late','ineligible'):
        data[f'/example/{name}/{case}']=example(name,case)
page=Path('index.html').read_text().replace('<a id="portalHome" href="/apps/web/selection">返回选股观察</a>　','')
page=page.replace('重新核对来源','重读离线快照').replace('点击重新核对会读取数据线发布和旧冻结文件，核对来源摘要和适用范围，不拉取新行情。','点击重读离线快照只会重读内嵌的核对结果，不访问源文件。')
page=page.replace('隔离环境','离线副本').replace('<main>','<main><p>离线版仅展示导出时的历史核对结果与合成练习。实时核对文件请使用本地服务版。</p>').replace('两份历史来源核对成功','导出时两份历史来源已核对')
page=page.replace("const serviceNotes=typeof location!=='undefined'&&location.protocol==='http:'&&location.hostname==='127.0.0.1'", 'const serviceNotes=false')
page=page.replace('fetch(','readBundle(').replace('<script>','<script>\nconst bundle='+json.dumps(data,ensure_ascii=False).replace('<',r'\u003c')+';\nasync function readBundle(path){return {ok:true,json:async()=>bundle[path]}}\n')
assert 'fetch(' not in page and 'SHARADAR:' not in page
Path('选股研究台.html').write_text(page)
assert Path('选股研究台.html').read_text()==page
print('offline',portal.digest(page.encode()))
