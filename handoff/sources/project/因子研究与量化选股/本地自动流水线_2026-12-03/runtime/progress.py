"""Render the current v2 scheduler snapshot on each local HTTP request."""

from datetime import datetime, timezone
import html
from pathlib import Path
from types import ModuleType

from configure import checked, control_bytes, require


def scope_summary(binding):
    evidence = checked(binding["upstream"]["integration_progress"])["full_scope_inventory"]
    scope = checked(binding["upstream"]["scope_catalog"])
    require((evidence["supported_definitions"],evidence["formal_components"],evidence["formal_work_units"],
             evidence["registered_tasks"]) == (527,578,1928,94), "PROGRESS_FORMAL_SCOPE")
    return {"supported_definitions":527,"formal_components":578,"formal_planned_work_units":1928,
        "registered_in_integration":94,"fiscal_configured_queue_pairs":binding["profiles"]["queue"]["tasks"],
        "enabled_execution": "配置队列" if binding["profiles"]["queue"]["execution_enabled"] else "仅财报 2011-04／05 程序验收",
        "other_queue_enabled":binding["profiles"]["queue"]["execution_enabled"],"scope_catalog":binding["upstream"]["scope_catalog"],
        "families":{name:{"definitions":len(row["sources"]),"components":row["component_count"],
                          "planned_work_units":row["source_work_units"],
                          "work_units_without_direct_binding":evidence["families"][name]["work_units_without_direct_binding"],
                          "next_step":row["next_step"]} for name,row in scope["families"].items()},
        "full_scope_complete":False}


def pre_run_snapshot():
    keys = ("pending","running","checking","passed","failed","blocked","paused","interrupted",
            "reused","calculated","check_passed","total")
    return {"schema_version":1,"stage":"calculation_correctness_only","updated_at":
            datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "counts":{k:0 for k in keys},"families":{},"active_tasks":[],"issues":[],
            "paused":None,"resources":{},"versions":{}}


def renderer(binding):
    ref = binding["upstream"]["renderer"]
    source, actual = control_bytes(ref["path"])
    require(actual == ref,"FROZEN_PRESENTATION_DRIFT")
    module = ModuleType("_runtime_frozen_presentation")
    module.__file__ = ref["path"]
    exec(compile(source,ref["path"],"exec"),module.__dict__)
    scope = scope_summary(binding)
    original_loader = module.load_status
    original_render = module.render

    def load_live(path):
        try:
            raw = original_loader(path)
            has_ledger = True
        except FileNotFoundError:
            raw = pre_run_snapshot()
            has_ledger = False
        queued = [{"id":key,"state":"pending"} for key in raw.get("pending_queue",[])]
        coverage = scope | {"this_ledger_tasks":raw["counts"]["total"], "ledger_observed":has_ledger}
        return raw | {"queued_tasks":queued,"full_scope_inventory":coverage}

    def render_live(snapshot=None,error=None):
        page = original_render(snapshot,error)
        if snapshot is None or error:
            return page
        coverage = snapshot["full_scope_inventory"]
        header = (
            '<section aria-label="全域范围"><h2>全域范围与执行状态</h2>'
            '<p>527 个定义 · 578 个输出分量 · 1,928 个计划工作单元。'
            '已登记 94 项用于整合预检，不能作为全域完成率。</p>'
            '<p>本运行入口可执行范围：'+html.escape(coverage["enabled_execution"])+
            "。"+("本地账本任务数 "+str(coverage["this_ledger_tasks"])+"。" if coverage["ledger_observed"]
                    else "等待调度器首份状态快照。")+"</p>")
        rows = [(name,str(row["definitions"]),str(row["planned_work_units"]),
                 str(row["work_units_without_direct_binding"])) for name,row in coverage["families"].items()]
        header += module.table(["任务族","定义","计划工作单元","尚未直接绑定"],rows)+"</section>"
        marker = '<section aria-label="里程碑">'
        require(page.count(marker) == 1,"FROZEN_PRESENTATION_SCOPE_SLOT")
        return page.replace(marker,header+marker,1)

    module.load_status = load_live
    module.render = render_live
    return module


def make_server(binding,port):
    ui = renderer(binding)
    return ui.ThreadingHTTPServer(("127.0.0.1",port),ui.handler_for(Path(binding["state_dir"])/"status.json"))


def serve(binding,port):
    with make_server(binding,port) as server:
        print(f"http://127.0.0.1:{server.server_port}/",flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0
