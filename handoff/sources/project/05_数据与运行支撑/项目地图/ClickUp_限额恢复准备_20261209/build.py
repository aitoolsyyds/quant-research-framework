"""Read local ClickUp sources and prepare one proposed update per existing object."""

from collections import defaultdict
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
MAP = HERE.parent
ROOT = MAP.parents[1]
LANES = MAP / "V1.2并行分派"
WORKSPACE = "1000000000000000"
LIST = "1000000000000000"
DOC = "14znrcgjc91-536"
PAGE = "14znrcgjc91-76"
CONTROLLER = "REF_REDACTED"
ZONE = ZoneInfo("Australia/Melbourne")
BOARD = "monthly/daily_month_next_after_wave26_board_recovery/managed_pair_candidate"
PAIR_JOB = BOARD + "/controller_runs/day01-month31-after-fiscal128"
CAPTURE = "portal/dec08_licensed_close_capture"


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "sha256": sha256(raw).hexdigest(), "bytes": len(raw)}


def native(name, path, under=LANES):
    return {"label": name, **pin(under / path)}


def collect():
    captured = datetime.now(ZONE)
    mapping = {row["key"]: row for row in read(MAP / "2026-12-05/remote_tasks.json")}
    names = {row["key"]: row["name"] for row in read(MAP / "2026-12-05/map_payload.json")["tasks"]}
    ack = MAP / "待同步/2026-12-09_V1.2_递归77六个旧桶ClickUp写入成功待读回.json"
    limit_file = MAP / "待同步/2026-12-09_V1.2_递归恢复5029结构键与ClickUp限额实测.json"
    last = MAP / "同步记录/2026-12-09_V1.2_现行日终实际收件与批准边界.json"
    records = [pin(path) for path in sorted((MAP / "待同步").glob("2026-12-09_V1.2_*.json"))
               if datetime.fromtimestamp(path.stat().st_mtime, ZONE) <= captured]
    joined = defaultdict(list)
    all_ids = {r["task_id"] for r in mapping.values()} | {PAGE}
    for index, ref in enumerate(records):
        ids = set(re.findall(r"14znrc[a-z0-9]+(?:-\d+)?", Path(ref["path"]).read_text()))
        for object_id in ids & all_ids:
            joined[object_id].append(index)

    source = {
        "brpa": native("BRPA原05→01→02", "selection/next_01_02_brpa_exact_handoff_candidate/run_004/RESULT.json"),
        "fy": native("WMT与MSFT的真实原值复跑", "selection/next_current_exact_handoff_candidate/fy2026_pit_ary_candidate/run_002/RESULT.json"),
        "fiscal": native("Wave26财报正式128月", "fiscal/wave26_next_frozen_candidate/adoption_candidate/FINAL_READBACK.json"),
        "cross": native("Cross26 2016年00桶正式原三账", "cross26/whole_2016_00_adoption_candidate/FINAL_READBACK.json"),
        "recursive": native("PRICE77固定截点64桶原三账", "technical/recursive77_remaining_nine_candidate/adoption_candidate/FINAL_READBACK.json"),
        "mcgd": native("MCGD 64桶逐证券原独验", "technical/recursive77_mcgd_endpoint_scan_candidate/scan-001/SUMMARY.json"),
        "mcgd57": native("MCGD 57负端点原逐步复现", "technical/recursive77_mcgd_negative57_rootcause_candidate/ACTUAL_FULL57.json"),
        "mcgd56": native("MCGD 56正超界原逐步复现", "technical/recursive77_mcgd_positive56_rootcause_candidate/ACTUAL_FULL56.json"),
        "old_daily": native("原日频根因与新位置无计算复验", "monthly/daily_month_next_after_wave26_candidate/daily01_producer_board_diagnostic/RESULT.json"),
        "day": native("日频01修复后实际A/B", BOARD + "/NATIVE_RESULT.json"),
        "month": native("日月原父、两路终态和同一inode释放", PAIR_JOB + "/NATIVE_TERMINAL_READBACK.json"),
        "pair": native("日月两条正式三账读回", "monthly/daily_month_next_after_wave26_board_recovery/follow_candidate/moderator_follow/FINAL_READBACK.json"),
        "tech": native("技术265原前缀重开独验", "technical/history_throughput_reuse/verified_prefix_replay_candidate/run-001/RESULT.json"),
        "scope": native("原剩余范围索引", "因子研究与量化选股/V1.2全量验收/remaining_scopes_current.json", ROOT),
        "close": native("12月8日原许可取件启动", CAPTURE + "/attempt-001/START.json"),
        "follower": native("原提案接续换用项目Python", CAPTURE + "/follower-runtime-swap-j_eahtxu/START.json"),
        "query": native("原05只读环境错误分型", "portal/current_close_next_live_preflight/native-query-errors-zj9winfc/RESULT.json"),
        "old_close": native("原05与Portal并发和重开", "portal/portal_05_concurrent_native_reopen/run_003/RESULT.json"),
        "portal": native("原Portal真实HTTP与DOM", "portal/current_portal_05_receipts_candidate/canonical-0eynb2c7/CANONICAL_READBACK.json"),
        "week": native("原04与Portal五日和四日历史周", "portal/historical_native_week_candidate/run_003/RESULT.json"),
        "hwcc": native("202105原同池与HWCC拒收", "selection/next_same_pool_hwcc_native_candidate/run_002/RESULT.json"),
        "cost": native("两历史窗原02、03、04及10基点复算", "selection/increment_and_cost_next_candidate/moderator_readback_0542/RESULT.json"),
        "browser": native("原Portal研究绩效真实界面", "portal/moderator_factor_cost_portal_9eqdwjzr/native-browser-navigation-lvuqrz2k/NATIVE_BROWSER_READBACK.json"),
        "etf": native("ETF开盘时点及原三入口拒收", "assets/etf_open_clock_venue_candidate/run_002/RESULT.json"),
        "option": native("原SPX与SPY结算实际读回", "assets/option_original_settlement_join_candidate/moderator_origin_03_04_w8YK47/READBACK.json"),
        "tiger": native("Tiger原21条本地命令及真实配置边界", "execution/tiger_readonly_then_paper_preflight/run_002/RESULT.json"),
        "calendar": native("运营日历已生效原版本", "05_数据与运行支撑/Investment_OS_2.0/domains/data_support/cash_core_calendar_release.json", ROOT),
    }
    assert read(Path(source["fiscal"]["path"]))["status"] == "WAVE26_FISCAL128_READBACK"
    assert read(Path(source["day"]["path"]))["status"] == "PASS"
    assert read(Path(source["month"]["path"]))["status"] == "ACTUAL_PAIR_DAY01_MONTH31_RELEASED"
    mcgd = read(Path(source["mcgd"]["path"]))
    assert mcgd["bucket_count"] == 64 and mcgd["securities"] == 2590
    assert read(Path(source["hwcc"]["path"]))["formal_remaining"] == 62
    presence = {name: path.is_file() for name, path in {
        "actual_05_receipt": LANES / CAPTURE / "attempt-001/RECEIPT.json",
        "actual_05_capture_failure": LANES / CAPTURE / "attempt-001/FAILURE.json",
        "actual_05_follower_result": LANES / CAPTURE / "prepare-001/RESULT.json",
        "recovery_joint_wait": LANES / PAIR_JOB / "WAIT.json",
        "recovery_joint_result": LANES / PAIR_JOB / "RESULT.json",
        "recovery_month_wait": LANES / PAIR_JOB / "month.exit.json",
    }.items()}
    assert not any(presence[k] for k in ("actual_05_receipt", "actual_05_capture_failure", "actual_05_follower_result")), "05_CHANGED_REFRESH_PROOF"
    assert all(presence[k] for k in ("recovery_joint_wait", "recovery_joint_result", "recovery_month_wait"))

    where = "原生证据"
    summary = {
        "01": ("保留历史判断卡及同证券交接负证。BRPA由SEC原件重建，原02的2,252项评分原样。同期获准卖一、显示量和项目实收不足，未新增目标。下一步只接获准的同证券、同截止实际原件。", ["brpa", "fy"]),
        "02": ("财报正式128/192月，49,305,672键。递归固定截点已正式64/64桶。Cross26 2016/00已正式收录。日月恢复后两条原A/B与实际父均通过、同锁释放、三账联合正式增96,573键，日频904/1,024、月频662/1,024。202105正式同池仍缺62席。202611正式资格未闭合，WMT和MSFT的真实隔离原值无新正式分数。", ["fiscal", "recursive", "cross", "old_daily", "month", "pair", "hwcc", "fy", "scope"]),
        "02:F03-03": ("Wave26两月一次提交784,080键，5,832个固定样本零差，累计128/192月、49,305,672键。Cross26 2016/00正式增255,840个HELD键与312个固定状态样本。PRICE77固定截点64/64桶正式，完整历史待验。MCGD普查2,590证券，1,972有限、618缺历史前缀。57个负值逐位复现，均先因递推超调，23个再触发非有限保护。另56个正超界中41个上越、15个低于区间。原冻结数值保留，独立修订验证待验。日频01属主修复后正式新增69,306键和72个固定样本，月频31正式新增27,267键和1,464个固定样本，复投0。技术265现有前缀已局部验重开，无新增正式整桶。", ["fiscal", "cross", "recursive", "mcgd", "mcgd57", "mcgd56", "old_daily", "day", "month", "pair", "tech", "scope"]),
        "02:F03-05": ("两段真实历史按原选股、原账及10个基点重放。202105起首窗固定50/50混合净结果+0.263%，较Mom12m低10.675个百分点。三期窗较Mom12m低78.471个百分点，低于两单因子。原04仍因缺62个同池财富席位拒绝完整基准，正式策略采用待验。", ["cost", "hwcc"]),
        "03": ("原现行正式运行仍待资金、风控批准和同账期初结算。SPY ETF真实历史研究账可对证，但同证券获准竞价、可执行数量和历史实收不齐。SPX和SPY正式期权准入无新增。Tiger未配置；交易与通知未获实际运行。", ["query", "etf", "option", "tiger"]),
        "03:X11": ("保留原03期权对账负证。SPX与SPY正式包均拒收，SPY真实原研究发现在场剩余1张，缺同账户实物交付及到账。私有结算路径保留单独验收，正式余额不改。", ["option"]),
        "03:X16": ("真实研究目标原02→03→04复跑有固定成本证据。正式Tiger配置尚空，原21条本地命令已验证未配置边界。先核实际账户类型、权限、资金、持仓和在途只读，再测模拟及同账对账。", ["cost", "tiger"]),
        "04": ("两策略原账独立重开。严格202105仍缺62席，HWCC隔离应收只使假设缺席降至61。原04与Portal实际重开五日及四日历史周，错周和旧修订拒收。现行日终和周报仍待批准的同一运行及结算。历史扣费结果原界面已验。", ["hwcc", "week", "cost", "browser"]),
        "04:S07-04": ("本轮原SPX现金结算与SPY实物原件核查仍缺正式准入或同账交付。SPY剩余1张的既有真实研究账保留。结算完成、现金到账和策略可用日期继续按实际凭据核实。", ["option"]),
        "04:S07-09": ("原留 202105 历史基准2,913席及正式缺证62席。混合和单因子净收益、同期SPY及差异已实跑。完整同池超额继续为空。保留HWCC原拒收与单席私有应收估值。", ["cost", "hwcc"]),
        "04:S07-17": ("Portal研究绩效原页面实测扣费对照、前一微秒、首次可见、刷新和2018与2021链接。原04历史五日与四日周报告可从各自原账重开，旧修订和错周拒收。现行业务报告须等真实获准同账运行。", ["browser", "week"]),
        "05": ("XNYS运营日历已发布，旧14日一致并新增9日。纽约12月8日已于墨尔本12月9日08:00 AEDT收盘，估值取件仅MSFT和WMT，原一次性进程364等08:30 AEDT，提案接续和只读候验已切换到项目Python。此批当日原件与登记待验。Portal旧许可原件并发重开验证只见等待或完整两条。正式03批准仍待。", ["calendar", "close", "follower", "query", "old_close", "portal"]),
        "05:D00-09": ("Portal原路由在缺收件时显示实际等待，旧真实归档在登记前一微秒不可见、登记首刻两条，坏私库显示不可核验。真实HTTP与DOM读回。另从原04重开两个历史周并检错周及旧修订。新现行真实收件和同账仍待。", ["portal", "old_close", "week"]),
        "05:AUTO-01": ("原定单次供应商探测仍只限MSFT与WMT估值。原取件PID364未重启，提案接续用项目Python，候验现区分ABI失败和未登记。按真实收盘、实收、原提案、发布与05登记顺序继续。实盘、正式当日模拟和外部通知仍需各自业务凭据。", ["close", "follower", "query"]),
    }
    stamp = captured.strftime("%Y%m%d-%H%M")
    targets = []
    for key, (impact, references) in summary.items():
        task = mapping[key]
        task_id = task["task_id"]
        marker = f"V1.2-RECOVERY-{stamp}-AEDT/{task_id}"
        refs = [source[ref] for ref in references]
        paths = "\n".join(f'- {item["label"]} · {Path(item["path"]).relative_to(ROOT)} · SHA-256 `{item["sha256"]}`'
                          for item in refs)
        fragment = f"## 最近进展 · 截至 {captured:%Y-%m-%d %H:%M} AEDT\n\n证据批次 {marker}\n\n{impact}\n\n{where}\n\n{paths}"
        targets.append({"key": key, "task_id": task_id, "task_name": names[key],
                        "title_url": f"https://example.invalid/private-resource", "mode": "merge_existing_description_only",
                        "marker": marker, "impact": impact, "evidence": refs, "ledger_sources": joined[task_id],
                        "proposed_markdown_fragment": fragment})
    assert set(joined) == {row["task_id"] for row in targets} | {PAGE}, "UNREVIEWED_NEW_LOCAL_OBJECT"
    status_marker = f"V1.2-RECOVERY-{stamp}-AEDT/{PAGE}"
    page_text = ("\n\n## V1.2 本机核验补记\n\n"
                 f"证据批次 {status_marker}\n\n本机证据观察截至 {captured:%Y-%m-%d %H:%M} AEDT。负责聊天 {CONTROLLER}。"
                 "\n\n六板块共30项，15项完整、13项部分、2项待验，计21.5/30（71.7%）。"
                 "\n\n01｜BRPA判断卡可复跑，02原分数保持。正式同期卖一和实收待补。"
                 "\n\n02｜财报128/192月，49,305,672键。Cross26 2016/00和递归固定截点64/64桶已正式。"
                 "MCGD 57个负端点及56个正超界均复现，仍待独立修订验证。日频01属主修复后与月频31正式联合新增96,573键，复投增量0。"
                 "\n\n03｜当前已批准运行仍待，ETF、期权和Tiger正式路径按各自原回执保留边界。"
                 "\n\n04｜历史五日及四日周可重开。扣费对照原界面通过，202105严格同池仍缺62席。"
                 "\n\n05｜跨年日历已生效。纽约12月8日收盘后，两证券许可取件及提案候验按实物推进。"
                 "\n\n后续同步时为本批逐对象登记ClickUp实读时点。")
    return {
        "snapshot_aedt": captured.isoformat(), "state": "LOCAL_PLAN_ONLY", "workspace_id": WORKSPACE, "list_id": LIST,
        "controller": CONTROLLER, "absolute_cutoff_is_business_observation_not_remote_update": True,
        "last_verified": read(last)["at"], "last_verified_source": pin(last),
        "limit_observed": read(limit_file)["observed_probe_at"],
        "limit_observed_source": pin(limit_file), "service_retry_estimate_only": read(limit_file)["reported_retry_at_approx"],
        "goal_source": pin(MAP / "V1.2全流程Goal.md"), "task_mapping_source": pin(MAP / "2026-12-05/remote_tasks.json"),
        "received_write_ack_unverified": read(ack), "received_write_ack_source": pin(ack),
        "terminal_presence_at_cutoff": presence, "queue_ref_index_base": 0, "queue_records": records,
        "tasks": targets,
        "page": {"document_id": DOC, "page_id": PAGE,
                 "url": f"https://example.invalid/private-resource",
                 "marker": status_marker, "mode": "append_once_after_exact_marker_read",
                 "impact": "六板块总进展和本批原生来源，按本机实际证据观察时点登记",
                 "evidence": [source[key] for key in ("brpa", "fiscal", "cross", "mcgd57", "pair", "week", "close", "portal")],
                 "ledger_sources": joined[PAGE], "proposed_markdown_append": page_text},
        "requests": {"same_connection_only": True, "account_check": 1, "initial_task_description_reads": len(targets),
                     "prior_ack_comment_reads_base": 2, "page_initial_reads": 1, "max_base_without_contention_or_pagination": 48,
                     "formula_for_snapshot": "18 + 2 * changed_tasks + 2 * changed_status_page"},
        "remote_calls_executed": 0,
    }


if __name__ == "__main__":
    candidate = collect()
    with (HERE / "PLAN.json").open("x") as output:
        json.dump(candidate, output, ensure_ascii=False, indent=2)
        output.write("\n")
