# 隔离接线约束

沿用项目根和 [02 规则](../AGENTS.md)。正式历史计算和策略验收均暂停。挂载 T7、修改文档或已有试算结果均不代表恢复授权。 以下约束仅用于对应冻结合同的来源绑定与预算核验，不决定全库调度。失败证据保留，修复效果按实际入口独立验证。

| 新增接线要求 | 已实现的执行约束与验证证据 |
| --- | --- |
| 复用原函数时显式绑定准确的模块、owner目录及任务范围；普通短模块名解析不能代替来源核对 | `technical_recursive77_dec13_orphan_storage_v2/checked_run_v2.py::validate_binding` 拒绝错误H、scope及compute入口；`ROOT_BINDING_CAPACITY_READBACK.json`复现旧错误owner并验证拒绝 |
| 原预算继承必须读取原scope真实charge，并计入已通过阶段与中断的保守耗时；数值前验证旧扣账不能消失 | 同目录`run.py::remaining`将原计时函数显式绑定原Q API；`checked_run_v2.py::remaining`核原charge存在及原扣账下界；原timer错误和unknown退出仍保留 |

后续新增隔离适配在其实际入口验证同类绑定，并以真实过去错误构造负例；仅测试配置或写好规则不代表业务通过。本表不增加工具、会话、权限或审批拦截。

## 2026-12-04 最新资源授权

用户明确要求按机器实际余量提高不合理限制。新隔离技术尝试采用 [资源profile](RESOURCE_PROFILE_20261204_HEADROOM_V1.json)：总进程树RSS2GiB、年度输出1GiB、线程2；CPU门1650%、研究进程RSS准入18GiB、磁盘保留40GiB。旧失败、旧1GiB/256MiB收据与累计耗时保留；不修改运行中冻结manifest，不追改历史通过。公式、样本、容差、独验、时序和参考池要求不变。每入口必须实际接通supervisor与validator并核验，保存profile不等于全局部署。
