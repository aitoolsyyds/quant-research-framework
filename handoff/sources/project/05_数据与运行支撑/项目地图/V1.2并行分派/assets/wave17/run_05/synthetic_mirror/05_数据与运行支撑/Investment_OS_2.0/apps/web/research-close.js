"use strict";

(() => {
  const form = document.querySelector(".close-query");
  const status = document.getElementById("close-status");
  const result = document.getElementById("close-result");
  const observationSummary = document.getElementById("current-close-observation");
  const fields = form.elements;
  const fragment = "#close-reports?";
  const phases = {
    pending: "待查",
    overdue: "逾期",
    ready: "已就绪",
    backfilled: "已补齐",
    non_trading_day: "休市",
  };
  const reasons = {
    exact_close_input_missing: "缺少真实收盘报价",
    one_or_more_exact_closes_missing: "缺少交易日收盘报价",
    one_or_more_managed_daily_reports_not_visible: "尚有交易日的受管日终未发布",
    weekend: "周末",
    "Thanksgiving Day": "感恩节",
    "Christmas Day": "圣诞节",
    "Memorial Day": "阵亡将士纪念日",
    "Independence Day observed": "独立日补假",
  };
  const errors = {
    CLOSE_SOURCE_NOT_CONFIGURED: ["unconfigured", "日终报表接口未配置"],
    CLOSE_PERIOD_NOT_COVERED: ["uncovered", "所选日期超出已登记的日终报表范围"],
    CLOSE_STRATEGY_NOT_COVERED: ["uncovered", "当前策略暂无日终报表"],
    MANAGED_CLOSE_NOT_REGISTERED: ["uncovered", "受管运行没有该日已登记的收盘报告"],
    MANAGED_WEEK_RUN_NOT_APPROVED: ["uncovered", "没有获准读取该运行的受管周报"],
    MANAGED_WEEK_CALENDAR_NOT_COVERED: ["uncovered", "原日历未覆盖所选完整交易周"],
    MANAGED_WEEK_STRATEGY_MISMATCH: ["uncovered", "所选策略与受管运行不符"],
    MANAGED_WEEK_OPENING_NAV_CONTRACT_MISMATCH: ["error", "相邻日终的期末与期初估值不一致"],
    MANAGED_WEEK_EXTERNAL_CASH_FLOW_UNSUPPORTED: ["error", "周内现金流超出原净值计算范围"],
    INVALID_CLOSE_QUERY: ["invalid", "请检查交易日期与可见时点。周汇总使用周一日期，时点须包含时区。"],
    CLOSE_HISTORY_BINDING_INVALID: ["error", "报表来源校验失败"],
  };
  let activeRequest;

  function publish(phase, message) {
    status.dataset.phase = phase;
    status.textContent = message;
  }

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  function time(value) {
    const node = element("time", value);
    node.dateTime = value;
    return node;
  }

  function details(items, className) {
    const list = element("dl", undefined, className);
    for (const [label, value] of items) {
      if (value == null) continue;
      const row = element("div");
      const description = element("dd");
      description.append(value);
      row.append(element("dt", label), description);
      list.append(row);
    }
    return list;
  }

  function show(report) {
    const scope = report.period === "week" ? "周汇总" : "日终";
    const managedWeek = report.managed_week;
    const reason = report.reason && (reasons[report.reason] ?? report.reason);
    publish(report.phase, [scope, report.date, phases[report.phase], reason].filter(Boolean).join(" · "));
    const missing = report.missing_sessions?.length ? report.missing_sessions.join("、") : null;
    const context = [
      ["报表可见时点（UTC）", time(report.reported_at)],
      ["受管报告范围", {
        managed_current_close: "受管模拟运行",
        isolated_historical_control: "隔离历史验收",
        isolated_05_managed_close_control: "隔离 03 测试账本与 05 报价",
      }[report.managed_close?.scope ?? managedWeek?.scope]],
      ["应收齐报价时点（UTC）", report.receipt_due_at && time(report.receipt_due_at)],
      [managedWeek ? "缺已发布日终的交易日" : "缺收盘报价的交易日", missing],
      ["缺收盘报价的标的数", report.missing_quote_keys?.length?.toString()],
    ];
    if (managedWeek) {
      const early = managedWeek.sessions.filter(day => day.close_type === "early");
      context.push(
        ["期初截面交易日", managedWeek.opening_session],
        ["期初估值依据", managedWeek.opening_basis && "本周首份日终锁定的上一交易日收盘"],
        ["提前收盘（UTC）", early.length ? early.map(day => day.close_at).join("、") : null],
        ["交易所休市", managedWeek.holidays.length
          ? managedWeek.holidays.map(day => day.date + " " + (reasons[day.reason] ?? day.reason)).join("、") : null],
      );
    }
    if (report.metrics) {
      const m = report.metrics;
      const currency = report.original_report.currency;
      context.push(
        ["期初净值", m.opening_nav + " " + currency],
        ["期末净值", m.closing_nav + " " + currency],
        ["扣费净收益", m.net_return_pct + "%"],
        ["费用", m.fees + " " + currency],
        ["收盘估值时间（UTC）", time(report.valuation_as_of)],
      );
    }
    result.append(details(context, "history-details"));

    const original = report.original_report;
    const version = report.period_version;
    const checkpoint = report.checkpoint;
    if (!original && !checkpoint) return;
    const evidence = element("details", undefined, "history-body");
    evidence.append(element("summary", "报表与原账本版本"));
    evidence.append(details([
      ["周期版本 SHA-256", version?.sha256],
      ["周期版本登记时间（UTC）", version && time(version.reported_at)],
      ["读取检查点 SHA-256", checkpoint?.sha256],
      ["读取检查点登记时间（UTC）", checkpoint && time(checkpoint.reported_at)],
      ["日终或周汇总估值口径", report.valuation_basis],
      ["原 04 报告 ID", original?.report_id],
      ["原风控版本 ID", managedWeek?.policy_id],
      ["上期收盘账本快照 ID", managedWeek?.opening_snapshot_id],
      ["05 报价读取截止（UTC）", report.managed_close?.quote_cutoff && time(report.managed_close.quote_cutoff)],
      ["本周期收盘账本快照 ID", report.ledger_snapshot_id],
      ["本周期账本事件上界", report.ledger_event_upper_seq?.toString()],
      ["原 03 账本截面 SHA-256", original?.ledger_snapshot_sha256],
      ["原 04 估值口径", original?.valuation_basis],
    ], "close-evidence"));
    result.append(evidence);
  }

  function showObservation(observation) {
    const { quotes, verified_close: verified } = observation;
    publish("uncovered", verified
      ? "该交易日无已批准运行，无可发布报告。"
      : "行情已接收，运行与报告状态待核查。");
    const fields = [
      ["行情接收", `本机已接收 ${quotes.row_count} 条日线，本交易日 ${quotes.session_row_count} 条`],
      ["本机接收时间（UTC）", time(quotes.received_at)],
      ["供应商首次发布时间", "未知"],
    ];
    if (verified) {
      fields.push(["状态核查时间（UTC）", time(verified.observed_at)],
        ["本机报表通知", "无可送达的现行报表"]);
    } else if (observation.verification_changed) {
      fields.push(["受管运行与报告", "来源登记有变化，状态待复核"]);
    }
    fields.push(["外部通知", "此 Portal 查询未启用"]);
    result.append(details(fields, "history-details"));
  }

  async function loadObservation(query, signal) {
    const selection = new URLSearchParams({ date: query.get("date"), reported_at: query.get("reported_at") });
    const response = await fetch(form.dataset.observationApi + "?" + selection, { signal, cache: "no-store" });
    const body = await response.json();
    if (signal.aborted) return;
    if (response.ok) {
      showObservation(body);
    } else if (body.error === "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE") {
      publish("pending", "该时点尚无已接收的行情回执。");
    } else {
      publish("error", "该时点的现行日终状态不可核验。");
    }
  }

  async function load() {
    activeRequest?.abort();
    result.replaceChildren();
    const hasQuery = location.hash.startsWith(fragment);
    observationSummary.hidden = hasQuery;
    if (!hasQuery) {
      publish("", "");
      return;
    }
    const query = new URLSearchParams(location.hash.slice(fragment.length));
    for (const name of ["period", "date", "reported_at", "managed_run", "managed_strategy"]) {
      fields.namedItem(name).value = query.get(name) ?? "";
    }
    const managedStrategy = query.has("managed_run") ? query.get("managed_strategy")?.trim() : "";
    query.delete("managed_strategy");
    query.set("strategy", managedStrategy || fields.namedItem("strategy").value);
    const requested = new AbortController();
    activeRequest = requested;
    publish("loading", "正在读取日终报表。");
    try {
      const response = await fetch(form.action + "?" + query, { signal: requested.signal, cache: "no-store" });
      const body = await response.json();
      if (requested.signal.aborted) return;
      if (response.ok) {
        show(body);
      } else if (["CLOSE_PERIOD_NOT_COVERED", "CLOSE_SOURCE_NOT_CONFIGURED"].includes(body.error)
          && query.get("period") === "day" && query.get("date") === form.dataset.currentSession
          && !query.has("managed_run")) {
        await loadObservation(query, requested.signal);
      } else {
        publish(...(errors[body.error] ?? ["error", "日终报表暂时无法读取"]));
      }
    } catch (error) {
      if (!requested.signal.aborted) {
        result.replaceChildren();
        publish("error", "日终报表暂时无法读取");
      }
    }
  }

  form.addEventListener("submit", (event) => {
    event.preventDefault();
    const query = new URLSearchParams(new FormData(form));
    query.delete("strategy");
    const managed = query.get("managed_run").trim();
    const managedStrategy = query.get("managed_strategy").trim();
    if (managed) query.set("managed_run", managed);
    else query.delete("managed_run");
    if (managed && managedStrategy) query.set("managed_strategy", managedStrategy);
    else query.delete("managed_strategy");
    query.set("reported_at", query.get("reported_at").trim() || new Date().toISOString());
    const hash = fragment + query;
    if (location.hash === hash) load();
    else location.hash = hash;
  });
  window.addEventListener("hashchange", load);
  load();
})();
