---
name: signal-handoff
description: Export or review this project's equity screening scores for the teammate's replay engine. Use for signal CSV contracts, score eligibility, timezone and next-session execution checks, or handoff acceptance.
---

# 选股信号交接

从板块 [教学样例](../../README.md) 的交接章节读取字段和样例。已有双方约定用已有字段。默认最小列是 `signal_available_at`、`symbol` 和 `score`。

1. 按每次评分的有效证券全集导出一行一个证券。信号时间用带偏移的 ISO 8601，另在元数据写市场时区。说明证券标识、分数方向、并列规则、股票池版本、缺行含义和打分频率。真实研究遇到代码复用或改名时提供稳定证券 ID 和历史映射。
2. 交付之前读回 CSV。核对时区、键唯一、分数有限、有效名数，以及评分截面早于约定可交易时点。试一条周末或节假日后的日历映射。取一批信号，用截断到该时点的源数据重算。仅评估标签缺失时仍保留可交付信号。把前瞻收益和未来可成交状态留在研究结果。
3. 与回测方对齐 Top-K 或权重、并列处理、缺行与空截面的处理、调仓日历、最早允许下单时点，以及无报价或停牌处置。用一批真实导出样例核对消费方读入计数、选中代码和模拟时点。若只有发出端可用，报告发出端证据与待验证的消费端。
