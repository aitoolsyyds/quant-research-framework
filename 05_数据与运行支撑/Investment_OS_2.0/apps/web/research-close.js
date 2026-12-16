"use strict";

(() => {
  const form = document.querySelector(".close-query");
  const status = document.getElementById("close-status");
  const result = document.getElementById("close-result");
  const observationSummary = document.getElementById("current-close-observation");
  const currentSummary = document.getElementById("current-managed-close");
  const currentState = document.getElementById("current-managed-close-state");
  const fields = form.elements;
  const liveView = form.dataset.liveView === "true";
  const fragment = "#close-reports?";
  const phases = {
    pending: "待查",
    overdue: "逾期",
    ready: "已就绪",
    backfilled: "已补齐",
    non_trading_day: "休市",
    uncovered: "在运行范围外",
  };
  const reasons = {
    exact_close_input_missing: "缺少真实收盘报价",
    one_or_more_exact_closes_missing: "缺少交易日收盘报价",
    one_or_more_managed_daily_reports_not_visible: "尚有交易日的受管日终未发布",
    managed_week_before_run: "所选交易周早于本次运行的首个交易日",
    awaiting_market_close: "待交易所收盘",
    managed_native_close_not_visible: "03 日终账本尚未可读",
    managed_daily_report_not_visible: "03 已关账，04 日报尚未发布",
    run_unavailable: "本次无法核验原运行与报告",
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
    CLOSE_REPORT_VERSION_MISMATCH: ["error", "该链接绑定的账本或报告版本不可用。"],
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

  function showOpeningExecution(events) {
    if (!events?.length) return;
    const orderSides = { buy: "买入", sell: "卖出" };
    const orderStates = {
      filled: "全部成交",
      partially_filled_cancelled: "部分成交，撤销余量",
      cancelled: "未成交，已撤销",
    };
    const orderReasons = {
      opening_capacity: "开盘可成交量不足",
      price_limit: "开盘价不满足委托限价",
      cash_reserve: "需保留目标现金",
    };
    const section = element("section", undefined, "history-body");
    const heading = element("h3", "开盘模拟执行（IOC）");
    heading.id = "opening-execution-title";
    section.setAttribute("aria-labelledby", heading.id);
    section.append(heading);
    for (const event of events) {
      section.append(details([
        ["开盘时间（UTC）", time(event.as_of)],
        ["入账时间（UTC）", time(event.recorded_at)],
        ["原账本事件序号", String(event.event_upper_seq)],
      ], "close-evidence"));
      const table = element("table");
      const head = element("thead");
      const header = element("tr");
      for (const label of ["标的", "方向", "请求数量", "实际成交", "撤销余量", "委托状态", "原因"]) {
        const cell = element("th", label);
        cell.scope = "col";
        header.append(cell);
      }
      head.append(header);
      const body = element("tbody");
      for (const order of event.opening_orders) {
        const row = element("tr");
        const causes = order.constraints.map(code => orderReasons[code] ?? `未知原因（${code}）`);
        for (const value of [order.security_id, orderSides[order.side] ?? "—", order.requested_quantity,
          order.filled_quantity, order.cancelled_quantity, orderStates[order.state] ?? "状态未知",
          causes.join("、") || "—"]) {
          row.append(element("td", value));
        }
        body.append(row);
      }
      table.append(head, body);
      const wrapper = element("div", undefined, "table-wrap");
      wrapper.append(table);
      section.append(wrapper);
    }
    result.append(section);
  }

  function showOpeningRejection(rejection) {
    if (!rejection) return;
    const reasons = {
      MANAGED_TARGET_EXECUTION_PRICE_LIMIT: "开盘价不满足委托限价",
      MANAGED_TARGET_OPEN_LIQUIDITY_NOT_PROVED: "开盘可成交量不足",
      MANAGED_TARGET_FEE_LIMIT: "费用超出限额",
      MANAGED_TARGET_NEGATIVE_BALANCE: "模拟后余额或持仓不符合风控要求",
    };
    const section = element("section", undefined, "history-body");
    const heading = element("h3", "开盘模拟整笔拒收");
    heading.id = "opening-rejection-title";
    section.setAttribute("aria-labelledby", heading.id);
    section.append(heading, details([
      ["执行结果", "未成交"],
      ["原因", reasons[rejection.reason] ?? "风控规则拒收，见原原因代码"],
      ["原原因代码", rejection.reason],
      ["标的", rejection.security_id],
      ["开盘时间（UTC）", time(rejection.as_of)],
      ["03 拒收登记时点（UTC）", time(rejection.recorded_at)],
      ["原 02 目标 ID", rejection.target_id],
      ["原风控版本 ID", rejection.policy_id],
      ["拒收前账本快照 ID", rejection.previous_ledger_id],
      ["原 03 拒收回执 SHA-256", rejection.receipt_sha256],
    ], "close-evidence"));
    result.append(section);
  }

  function showClosingPortfolio(portfolio) {
    if (!portfolio) return;
    const section = element("section", undefined, "history-body");
    section.append(element("h3", "期末现金与持仓"));
    section.append(details([
      ["期末现金", portfolio.cash + " " + portfolio.currency],
      ["期末净值", portfolio.nav + " " + portfolio.currency],
      ["运行累计费用", portfolio.fees_to_date + " " + portfolio.currency],
      ["账本事件上限", String(portfolio.event_upper_seq)],
    ], "close-evidence"));
    if (portfolio.positions.length) {
      const table = element("table");
      const head = element("thead");
      const header = element("tr");
      for (const label of ["证券 ID", "股数", "收盘估值", "估值时点（UTC）"]) {
        const cell = element("th", label);
        cell.scope = "col";
        header.append(cell);
      }
      head.append(header);
      const body = element("tbody");
      for (const leg of portfolio.positions) {
        const row = element("tr");
        for (const value of [leg.instrument_id, leg.quantity, leg.mark + " " + portfolio.currency, time(leg.mark_as_of)]) {
          row.append(element("td", value));
        }
        body.append(row);
      }
      table.append(head, body);
      const wrapper = element("div", undefined, "table-wrap");
      wrapper.append(table);
      section.append(wrapper);
    } else {
      section.append(element("p", "该账本截面没有持仓。"));
    }
    result.append(section);
  }

  function show(report) {
    const managedWeek = report.managed_week;
    const coverage = managedWeek?.coverage;
    let scope = report.period === "week" ? "周汇总" : "日终";
    if (coverage?.included_sessions.length) scope += "（部分交易日）";
    const reason = report.reason && (reasons[report.reason] ?? report.reason);
    publish(report.phase, [scope, report.date, phases[report.phase], reason].filter(Boolean).join(" · "));
    const missing = report.missing_sessions?.length ? report.missing_sessions.join("、") : null;
    const context = [
      ["报表可见时点（UTC）", time(report.reported_at)],
      ["受管报告范围", {
        managed_current_close: "受管模拟运行",
        isolated_historical_control: "隔离历史验收",
        isolated_05_managed_close_control: "隔离 03 测试账本与 05 报价",
      }[report.managed_close?.scope ?? managedWeek?.scope ?? report.scope]],
      ["计划收盘时点（UTC）", report.scheduled_close_at && time(report.scheduled_close_at)],
      ["应收齐报价时点（UTC）", report.receipt_due_at && time(report.receipt_due_at)],
      [managedWeek ? "缺已发布日终的交易日" : "缺收盘报价的交易日", missing],
      ["缺收盘报价的标的数", report.missing_quote_keys?.length?.toString()],
    ];
    if (managedWeek) {
      const early = managedWeek.sessions.filter(day => day.close_type === "early");
      context.push(
        ["期初截面交易日", managedWeek.opening_session],
        ["本次运行覆盖的交易日", coverage?.included_sessions.join("、") || null],
        ["运行前的交易日", coverage?.before_run_sessions.join("、") || null],
        ["期初估值依据", {
          approved_opening_settle_pinned_by_first_daily_report: "本周首份日报锁定的 03 开账快照",
          previous_session_close_pinned_by_first_daily_report: "本周首份日报锁定的上一交易日收盘",
        }[managedWeek.opening_basis]],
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
    showClosingPortfolio(report.closing_portfolio);
    showOpeningExecution(report.opening_execution);
    showOpeningRejection(report.opening_rejection);
    if (report.research_feedback_receipts?.length) {
      const receipts = element("details", undefined, "history-body");
      receipts.append(element("summary", "已收研究反馈"));
      for (const receipt of report.research_feedback_receipts) {
        receipts.append(details([
          ["接收板块", receipt.consumer],
          ["首次收件时间（UTC）", time(receipt.received_at)],
          ["回执 ID", receipt.receipt_id],
        ], "close-evidence"));
      }
      result.append(receipts);
    }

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
      ["原风控版本 ID", managedWeek?.policy_id ?? report.closing_portfolio?.policy_id],
      ["上期收盘账本快照 ID", managedWeek?.opening_snapshot_id],
      ["05 报价读取截止（UTC）", report.managed_close?.quote_cutoff && time(report.managed_close.quote_cutoff)],
      ["本周期收盘账本快照 ID", report.ledger_snapshot_id],
      ["本周期账本事件上界", report.ledger_event_upper_seq?.toString()],
      ["原 03 账本截面 SHA-256", original?.ledger_snapshot_sha256],
      ["原 04 估值口径", original?.valuation_basis],
    ], "close-evidence"));
    if (managedWeek?.daily_dependencies?.length) {
      const list = element("ul");
      for (const daily of managedWeek.daily_dependencies) {
        const query = new URLSearchParams({period: "day", date: daily.date, reported_at: daily.registered_at,
          managed_run: managedWeek.source_run_id, managed_strategy: report.strategy,
          expected_ledger_id: daily.ledger_snapshot_id, expected_report_id: daily.report_id});
        const link = element("a", daily.date + " 日报");
        link.href = fragment + query;
        const item = element("li");
        item.append(link);
        list.append(item);
      }
      evidence.append(element("h3", "周报使用的日报版本"), list);
    }
    result.append(evidence);
  }

  function quoteStatus(quotes) {
    const text = {
      awaiting_market_close: "该交易日尚未收盘。",
      awaiting_registered_05_receipt: "已收盘，等待 05 登记获准的日终行情。",
      non_trading_session: "该日期没有常规交易会话。",
      unavailable: "暂无法核验 05 收件。",
    }[quotes.status];
    return text ?? `已登记 ${quotes.session_row_count} 条日终行情。`;
  }

  function showObservation(observation) {
    const { quotes, verified_close: verified } = observation;
    if (quotes.status !== "received") {
      publish(quotes.status === "non_trading_session" ? "non_trading_day" : "pending", quoteStatus(quotes));
      if (quotes.market_close_at) {
        result.append(details([["纽约交易日收盘（UTC）", time(quotes.market_close_at)]], "history-details"));
      }
      return;
    }
    publish("uncovered", verified
      ? "该交易日无已批准运行，无可发布报告。"
      : "行情已接收，运行与报告状态待核查。");
    const fields = [
      ["行情接收", `本机已接收 ${quotes.row_count} 条日线，本交易日 ${quotes.session_row_count} 条`],
      ["本机接收时间（UTC）", time(quotes.received_at)],
      ["供应商首次发布时间", "未知"],
    ];
    if (quotes.registered_at) fields.push(["05 登记时间（UTC）", time(quotes.registered_at)]);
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
    } else if (body.error === "CURRENT_CLOSE_OBSERVATION_NOT_FOUND") {
      publish(...errors.CLOSE_PERIOD_NOT_COVERED);
    } else {
      publish("error", "该时点的现行日终状态不可核验。");
    }
  }

  async function loadCurrent(signal) {
    currentState.textContent = "正在读取现行日终。";
    const response = await fetch(form.dataset.observationApi + "?view=current", { signal, cache: "no-store" });
    const body = await response.json();
    if (signal.aborted) return;
    if (!response.ok) throw new Error("current_close_unavailable");
    const state = {
      no_approved_run: "该交易日无已批准的受管模拟运行，暂无现行日终或周汇总。",
      approved_awaiting_first_close: "已批准运行，等待其首个交易日收盘。",
      awaiting_market_close: "已登记交易日历内，首场交易尚未收盘。",
      calendar_not_covered: "已登记交易日历未覆盖当前纽约日期。",
    }[body.status];
    currentState.replaceChildren();
    if (body.date) currentState.append(element("p", `最近已收盘交易日 ${body.date}（纽约）`));
    if (body.market_session) {
      const market = body.market_session;
      currentState.append(element("p", `${market.date}（纽约） ${quoteStatus(market)}`));
    }
    if (body.last_closed_quotes?.status === "received" && body.last_closed_quotes.date !== body.market_session?.date) {
      const record = body.last_closed_quotes;
      currentState.append(element("p", `${record.date}（纽约） ${quoteStatus(record)}`));
    }
    if (state) currentState.append(element("p", state));
    if (body.run_setup) {
      const setup = body.run_setup;
      const policyMessage = {
        effective: "已有生效的美元模拟策略配置。",
        missing_effective_usd: "请确认以美元计价的模拟策略、计划资金及风控配置。",
        unavailable: "暂无法核验模拟策略配置。",
      }[setup.configuration_status];
      if (policyMessage) {
        const row = element("p", policyMessage);
        const configEntry = element("a", "查看模拟策略配置");
        configEntry.href = "/apps/web/user-config";
        row.append(" ", configEntry);
        currentState.append(row);
      }
      const scopes = {value: "价值", short_term: "短期", combined: "合并"};
      const draftMessages = {
        missing: "待保存首跑资金草案",
        policy_changed: "策略配置已变更，待重新保存首跑资金草案",
        unavailable: "暂无法核验首跑资金草案",
        pending_run_approval: "首跑资金草案已核对，待运行批准",
      };
      for (const [scope, status] of Object.entries(setup.opening_draft_status ?? {})) {
        if (scopes[scope] && draftMessages[status]) {
          currentState.append(element("p", `${scopes[scope]}策略 · ${draftMessages[status]}`));
        }
      }
      currentState.append(element("p", "登记运行批准时需绑定同一运行的上一交易日期末结算截面。"));
      const window = body.next_opening_window;
      if (window) {
        const melbourne = new Intl.DateTimeFormat("zh-CN", {
          month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit",
          hourCycle: "h23", timeZone: "Australia/Melbourne",
        });
        const baseline = melbourne.format(new Date(window.baseline_close_at));
        const first = melbourne.format(new Date(window.first_open_at));
        currentState.append(element("p", `日历最早窗口（墨尔本） · ${baseline} 期初结算 · ${first} 首日开盘。需先完成配置与批准。`));
      }
    }
    for (const run of body.runs) {
      const label = phases[run.status] ?? reasons[run.status] ?? "状态待核查";
      const row = element("p", run.strategy ? `${run.strategy} · ${label}` : label);
      if (run.strategy && run.status !== "run_unavailable") {
        for (const [period, date, text] of [["day", body.date, "查看日终"], ["week", body.week, "查看周汇总"]]) {
          const entry = element("a", text);
          const query = new URLSearchParams({ period, date, reported_at: body.reported_at,
            managed_run: run.run_id, managed_strategy: run.strategy });
          entry.href = fragment + query;
          row.append(" · ", entry);
        }
      }
      currentState.append(row);
    }
  }

  async function load() {
    activeRequest?.abort();
    result.replaceChildren();
    const hasQuery = location.hash.startsWith(fragment);
    observationSummary.hidden = hasQuery;
    currentSummary.hidden = hasQuery || !liveView;
    const requested = new AbortController();
    activeRequest = requested;
    if (!hasQuery) {
      publish("", "");
      if (!liveView) return;
      try {
        await loadCurrent(requested.signal);
      } catch (error) {
        if (!requested.signal.aborted) currentState.textContent = "现行日终暂不可读。";
      }
      return;
    }
    const query = new URLSearchParams(location.hash.slice(fragment.length));
    for (const name of ["period", "date", "reported_at", "managed_run", "managed_strategy"]) {
      fields.namedItem(name).value = query.get(name) ?? "";
    }
    const managedStrategy = query.has("managed_run") ? query.get("managed_strategy")?.trim() : "";
    query.delete("managed_strategy");
    query.set("strategy", managedStrategy || fields.namedItem("strategy").value);
    publish("loading", "正在读取日终报表。");
    try {
      const response = await fetch(form.action + "?" + query, { signal: requested.signal, cache: "no-store" });
      const body = await response.json();
      if (requested.signal.aborted) return;
      if (response.ok) {
        const differs = (field, actual) => query.has(field) && query.get(field) !== actual;
        if (differs('expected_ledger_id', body.ledger_snapshot_id)
            || differs('expected_report_id', body.original_report?.report_id)) {
          result.replaceChildren();
          publish(...errors.CLOSE_REPORT_VERSION_MISMATCH);
          return;
        }
        show(body);
      } else if (["CLOSE_PERIOD_NOT_COVERED", "CLOSE_SOURCE_NOT_CONFIGURED"].includes(body.error)
          && query.get("period") === "day"
          && !query.has("managed_run") && !query.has("expected_ledger_id") && !query.has("expected_report_id")) {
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
