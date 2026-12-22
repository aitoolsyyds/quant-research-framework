"""Present configured range separately from the sole live scheduler status snapshot."""
import html
import importlib.util
from pathlib import Path

from bundle import RUNTIME, checked, control_bytes, require

FAMILIES = (
    ("FISCAL162","财报 162",9,"已登记九个两月任务"),
    ("MONTHLY_MOM2","MomRev / MomVol",1,"2010-01，5,190 键，48 个独立样本"),
)


def renderer(binding):
    src=RUNTIME/"progress.py"
    text,pin=control_bytes(src)
    require(pin["sha256"]=="c7bd42a559e7782dbcac84157e59b23a9200a29fb3752b7c4fc50fc31d3f1ff2", "FROZEN_RUNTIME_PRESENTATION_DRIFT")
    spec=importlib.util.spec_from_file_location("_multifamily_frozen_runtime_progress",src)
    runtime=importlib.util.module_from_spec(spec)
    exec(compile(text,str(src),"exec"),runtime.__dict__)
    ui=runtime.renderer(binding | {"state_dir":binding["active_state_dir"]})
    original_load=ui.load_status
    original_render=ui.render
    ordering=checked(binding["control_diff"])["ordered_tasks"]
    expected_config=binding["config"]["sha256"]
    displayed=list(FAMILIES)
    family_counts=binding["configured_family_counts"]
    if family_counts.get("PRICE265_PROGRAM_VALIDATION"):
        displayed.append(("PRICE265_PROGRAM_VALIDATION","PRICE265 程序验收",family_counts["PRICE265_PROGRAM_VALIDATION"],
                          "948 键递归对照，单列程序验收"))
    if family_counts.get("PROGRAM_VALIDATION"):
        displayed.append(("PROGRAM_VALIDATION","财报 GC 程序验收",family_counts["PROGRAM_VALIDATION"],
                          "两月 00 桶的性能对照与结果一致性"))

    def load(path):
        snapshot=original_load(path)
        info=snapshot["full_scope_inventory"]
        require(info["supported_definitions"]==527 and info["formal_planned_work_units"]==1928,
                "EXACT_FULL_RESEARCH_SCOPE")
        cfg_active=snapshot.get("versions",{}).get("config_sha256")==expected_config
        info.update(enabled_execution=("财报与月度动量同账本" if cfg_active else "联合配置已备妥，当前账本尚未采用此配置"),
                    registered_in_active_candidate=sum(row[2] for row in displayed),active_multifamily_config_observed=cfg_active,
                    full_scope_complete=False,
                    configured_families={key:{"configured":n,"observed":snapshot["families"].get(key,{}).get("counts",{})}
                                         for key,_,n,_ in displayed})
        pending=set(snapshot.get("pending_queue",[]))
        snapshot["queued_tasks"]=[{"id":k,"state":"pending"} for k in ordering if k in pending]
        return snapshot

    def render(snapshot=None,error=None):
        page=original_render(snapshot,error)
        if snapshot is None or error:
            return page
        info=snapshot["full_scope_inventory"]
        rows=[]
        for key,label,n,scope in displayed:
            counts=info["configured_families"][key]["observed"]
            rows.append((label,str(n),str(counts.get("total",0)),str(counts.get("check_passed",0)),scope))
        headline="当前状态来自联合配置" if info["active_multifamily_config_observed"] else "当前状态来自既有配置"
        block='<section aria-label="当前队列分族"><h2>当前队列分族</h2><p>'+html.escape(headline)+'</p>'
        block+=ui.table(["任务族","候选登记","账本任务","已检验通过","候选范围"], rows)+"</section>"
        marker='<section aria-label="里程碑">'
        require(page.count(marker)==1,"FROZEN_PROGRESS_SLOT")
        return page.replace(marker,block+marker,1)

    ui.load_status=load
    ui.render=render
    return ui


def make_server(binding,port):
    ui=renderer(binding)
    return ui.ThreadingHTTPServer(("127.0.0.1",port),ui.handler_for(Path(binding["active_state_dir"])/"status.json"))


def serve(binding,port):
    with make_server(binding,port) as http:
        print(f"http://127.0.0.1:{http.server_port}/",flush=True)
        try:
            http.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0
