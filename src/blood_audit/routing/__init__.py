"""责任通道层：谁在线、谁接哪一段、谁先领到这条链。

四个模块分工明确：

* :mod:`blood_audit.routing.registry` —— **注册表**：把配血岗、临床医师、
  床旁护理、医务科四类责任通道登记在册，记工号、科室、值班时段、在线状态与
  哨兵状态（通道不可达）。「人不在岗」与「通道挂了」分开记，处置路径不同。
* :mod:`blood_audit.routing.duty` —— **值班表**：把「班次 → 人」做成版本化
  配置，按当前时间解析在岗责任方，并管跨班交接（班次边界前后各留 15 分钟
  交接窗，跨窗时责任方切到下一班）。
* :mod:`blood_audit.routing.dispatch` —— **派发**：按版本化环节配置
  （``route_table.yaml``）把棒交到下一位责任人手上，用 claim 锁保证一条链同一
  时刻只有一个责任方领得到；没人可派时停在原地并标红，**不自动派给旁岗**。
  每次认领同时签一份**租约**（到期时间 + 心跳），到期没续自动回收。
* :mod:`blood_audit.routing.lease` —— **租约**：认领的到期口径与心跳规则。
  锁只解决并发，租约解决宕机——责任人断线不续租，棒会自己回到待认领。
* :mod:`blood_audit.routing.fallback` —— **兜底路由**：找不到当班人时的
  例外处置——本科室备份人 → 同一梯队其他班次 → 输血科值班岗逐跳找人，每跳
  都留痕；连续两跳无人认领即升级到三级升级链（不静默等待）。

对应源产品客户端 crate 导出面上的**身份注册 + 协调派发**两项职责：先把身份
登记清楚，协调派发才有对象可派；派发要有唯一归属，不能一条链同时落在两个人
身上。租约对应同一条主路径上的**在途可中止**与**失联即告警**。
"""

from __future__ import annotations

from .fallback import (
    DEFAULT_FALLBACK_CONFIG_PATH,
    ESCALATION_LEVEL_NURSE_LEAD,
    EVENT_FALLBACK_ATTEMPT,
    EVENT_FALLBACK_DISPATCHED,
    EVENT_FALLBACK_ESCALATED,
    FALLBACK_ERROR_CODES,
    FALLBACK_STATUS_DISPATCHED,
    FALLBACK_STATUS_STAYED,
    HOP_CLAIM_CONFLICT,
    HOP_GRANTED,
    HOP_NO_STAFF,
    HOP_OFF_DUTY,
    HOP_UNREACHABLE,
    KIND_BACKUP,
    KIND_BLOOD_BANK_DUTY,
    KIND_SIBLING_SHIFT,
    FallbackConfig,
    FallbackError,
    FallbackHop,
    FallbackOutcome,
    FallbackRouter,
    FallbackTarget,
    load_fallback_config,
)
from .dispatch import (
    DEFAULT_ROUTE_TABLE_PATH,
    EVENT_ALL_OFFLINE,
    EVENT_CLAIM_CONFLICT,
    EVENT_CLAIM_RELEASED,
    EVENT_DISPATCHED,
    EVENT_LEASE_EXPIRED,
    EVENT_NO_CHANNEL,
    EVENT_NO_ON_DUTY,
    ROUTE_ERROR_CODES,
    STATUS_DISPATCHED,
    STATUS_STAYED,
    STATUS_SUPERSEDED,
    Claim,
    ClaimOutcome,
    DispatchError,
    DispatchOutcome,
    Dispatcher,
    RouteDecision,
    RouteRule,
    RouteTable,
    describe,
    load_route_table,
)
from .duty import (
    DEFAULT_DUTY_TABLE_PATH,
    DUTY_ERROR_CODES,
    EVENT_DUTY_HANDOVER,
    EVENT_DUTY_HANDOVER_PREPARE,
    EVENT_DUTY_NO_ON_DUTY,
    PHASE_HANDOVER_DONE,
    PHASE_HANDOVER_PENDING,
    PHASE_LABELS,
    PHASE_NO_ON_DUTY,
    PHASE_ON_DUTY,
    DutyError,
    DutyResolution,
    DutyShift,
    DutyTable,
    HandoverItem,
    HandoverRecord,
    apply_handover,
    load_duty_table,
    plan_handover,
)
from .lease import (
    LEASE_ERROR_CODES,
    ClaimLease,
    LeaseError,
    LeaseOutcome,
    LeasePolicy,
    ReclaimRecord,
    describe_lease,
)
from .registry import (
    CHANNEL_ROLES,
    ROLE_LABELS,
    ChannelRole,
    RegistryError,
    ResponsibleChannel,
    ResponsibilityRegistry,
    default_registry,
)

__all__ = [
    "CHANNEL_ROLES",
    "DEFAULT_DUTY_TABLE_PATH",
    "DEFAULT_FALLBACK_CONFIG_PATH",
    "DEFAULT_ROUTE_TABLE_PATH",
    "DUTY_ERROR_CODES",
    "ESCALATION_LEVEL_NURSE_LEAD",
    "EVENT_ALL_OFFLINE",
    "EVENT_CLAIM_CONFLICT",
    "EVENT_CLAIM_RELEASED",
    "EVENT_DISPATCHED",
    "EVENT_DUTY_HANDOVER",
    "EVENT_DUTY_HANDOVER_PREPARE",
    "EVENT_DUTY_NO_ON_DUTY",
    "EVENT_FALLBACK_ATTEMPT",
    "EVENT_FALLBACK_DISPATCHED",
    "EVENT_FALLBACK_ESCALATED",
    "EVENT_LEASE_EXPIRED",
    "EVENT_NO_CHANNEL",
    "EVENT_NO_ON_DUTY",
    "FALLBACK_ERROR_CODES",
    "FALLBACK_STATUS_DISPATCHED",
    "FALLBACK_STATUS_STAYED",
    "HOP_CLAIM_CONFLICT",
    "HOP_GRANTED",
    "HOP_NO_STAFF",
    "HOP_OFF_DUTY",
    "HOP_UNREACHABLE",
    "KIND_BACKUP",
    "KIND_BLOOD_BANK_DUTY",
    "KIND_SIBLING_SHIFT",
    "LEASE_ERROR_CODES",
    "PHASE_HANDOVER_DONE",
    "PHASE_HANDOVER_PENDING",
    "PHASE_LABELS",
    "PHASE_NO_ON_DUTY",
    "PHASE_ON_DUTY",
    "ROLE_LABELS",
    "ROUTE_ERROR_CODES",
    "STATUS_DISPATCHED",
    "STATUS_STAYED",
    "STATUS_SUPERSEDED",
    "ChannelRole",
    "Claim",
    "ClaimLease",
    "ClaimOutcome",
    "DispatchError",
    "DispatchOutcome",
    "Dispatcher",
    "DutyError",
    "DutyResolution",
    "DutyShift",
    "DutyTable",
    "FallbackConfig",
    "FallbackError",
    "FallbackHop",
    "FallbackOutcome",
    "FallbackRouter",
    "FallbackTarget",
    "HandoverItem",
    "HandoverRecord",
    "LeaseError",
    "LeaseOutcome",
    "LeasePolicy",
    "ReclaimRecord",
    "RegistryError",
    "ResponsibleChannel",
    "ResponsibilityRegistry",
    "RouteDecision",
    "RouteRule",
    "RouteTable",
    "apply_handover",
    "default_registry",
    "describe",
    "describe_lease",
    "load_duty_table",
    "load_fallback_config",
    "load_route_table",
    "plan_handover",
]
