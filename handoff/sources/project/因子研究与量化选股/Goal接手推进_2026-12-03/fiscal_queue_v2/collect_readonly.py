"""Use the original archive-aware collection flow with versioned ordinary evidence."""
from types import FunctionType,SimpleNamespace
from pathlib import Path
import json
import ledger_context as lc
import evidence_v2
HERE=Path(__file__).resolve().parent

def collect():
    context,official=lc.load();v1=lc.archive.v1
    ordinary=FunctionType(v1.previous.collect.__code__,v1.previous.collect.__globals__|{'verify':evidence_v2.verify})
    combined=FunctionType(v1.collect.__code__,v1.collect.__globals__|{'previous':SimpleNamespace(collect=ordinary)})
    result,stats=combined(context,verify_body=v1.verify_payloads,existing=official['index']['pairs'])
    result=lc.archive.isolate(result,official['index']['pairs'])
    return dict(status='VERSIONED_ARCHIVE_AWARE_READONLY_COLLECTION',report=result,archive_stats=stats,official_periods=len(official['official']),official_keys=sum(official['official'].values()),official_write=False)

def json_ready(value):
    if isinstance(value,Path):
        return str(value)
    if isinstance(value,dict):
        result={}
        for key,item in value.items():
            key=str(key) if isinstance(key,Path) else key
            if key in result:
                raise ValueError('JSON key collision after path conversion')
            result[key]=json_ready(item)
        return result
    if isinstance(value,(list,tuple)):
        return [json_ready(item) for item in value]
    return value

if __name__=='__main__':
    result=collect();(HERE/'collected_readonly.json').write_text(json.dumps(json_ready(result),ensure_ascii=False,indent=2));print(json.dumps(dict(verified=len(result['report']['verified']),exceptions=result['report']['exceptions'],incomplete_pairs=result['report']['incomplete_pairs'],official_write=False),ensure_ascii=False))
