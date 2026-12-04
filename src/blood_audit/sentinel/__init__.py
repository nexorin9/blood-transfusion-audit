"""失联哨兵：通道存活探针、哨兵状态机与三级升级链。

包内分工：

- :mod:`blood_audit.sentinel.probe` —— **存活探针**：每个通道一条探针，连续
  失败达阈值即置哨兵，恢复即解除；探针状态是「这条通道此刻联不联得上」的
  唯一真源。
- :mod:`blood_audit.sentinel.escalation` —— **三级升级链**（护士长 → 输血科 →
  医务科）：告警发出去没人管就往上找，每一级有响应时限，超时自动升下一级，
  响应即关闭；升级记录只增不改。
- :mod:`blood_audit.sentinel.notify` —— **告警出站**（出站 ⑤）：漏环与超时
  告警真的发到院内消息群；限频合并、失败可见、连续失败置哨兵并转投备份
  通道。

对应源产品客户端 crate 导出面上的**失联哨兵**职责（``pub use transport::{
ENGINE_CORE_DEAD_SENTINEL, …}``——失联哨兵常量在导出面可核验；源
``transport.rs`` 实现本轮未摘录，只作语义参照）：**在途节点失联要立刻变成
一件看得见的事**，而不是让调用方安静地等到超时。

本轮自实现的部分：探针阈值口径、哨兵触发与恢复的留痕、哨兵与兜底路由
之间的接缝（哨兵触发 → 按兜底顺序切备用；探针恢复 → 重新纳入派发队列），
以及升级链的级别配置、时限流转与不可改写的升级台账。
"""

from __future__ import annotations

from .escalation import (
    CASE_CLOSED,
    CASE_OPEN,
    DEFAULT_ESCALATION_CONFIG_PATH,
    ESCALATION_ERROR_CODES,
    ESCALATION_LEVEL_BLOOD_BANK,
    ESCALATION_LEVEL_MEDICAL_AFFAIRS,
    ESCALATION_LEVEL_NURSE_LEAD,
    RECORD_OPEN,
    RECORD_RESPONDED,
    RECORD_TIMEOUT,
    EscalationCase,
    EscalationChain,
    EscalationConfig,
    EscalationError,
    EscalationLevel,
    EscalationOutcome,
    EscalationRecord,
    load_escalation_config,
)
from .notify import (
    CHANNEL_NOTIFY_BACKUP,
    CHANNEL_NOTIFY_PRIMARY,
    DEFAULT_CONSOLE_BASE_URL,
    NOTIFY_ERROR_CODES,
    NOTIFY_STATUS_DIVERTED,
    NOTIFY_STATUS_FAILED,
    NOTIFY_STATUS_MERGED,
    NOTIFY_STATUS_SENT,
    AlertNotice,
    NotifyError,
    NotifyOutcome,
    Notifier,
    console_link_for,
    notify_message_for,
)
from .probe import (
    BEDSIDE_RETURN_CHANNEL,
    LivenessProbe,
    PROBE_KIND_BEDSIDE,
    PROBE_KIND_NOTIFY,
    PROBE_KIND_RESPONSIBILITY,
    PROBE_KINDS,
    ProbeState,
    ProbeVerdict,
    SENTINEL_ERROR_CODES,
    SentinelProbeError,
)

__all__ = [
    "BEDSIDE_RETURN_CHANNEL",
    "CASE_CLOSED",
    "CASE_OPEN",
    "CHANNEL_NOTIFY_BACKUP",
    "CHANNEL_NOTIFY_PRIMARY",
    "DEFAULT_CONSOLE_BASE_URL",
    "DEFAULT_ESCALATION_CONFIG_PATH",
    "ESCALATION_ERROR_CODES",
    "ESCALATION_LEVEL_BLOOD_BANK",
    "ESCALATION_LEVEL_MEDICAL_AFFAIRS",
    "ESCALATION_LEVEL_NURSE_LEAD",
    "AlertNotice",
    "EscalationCase",
    "EscalationChain",
    "EscalationConfig",
    "EscalationError",
    "EscalationLevel",
    "EscalationOutcome",
    "EscalationRecord",
    "LivenessProbe",
    "NOTIFY_ERROR_CODES",
    "NOTIFY_STATUS_DIVERTED",
    "NOTIFY_STATUS_FAILED",
    "NOTIFY_STATUS_MERGED",
    "NOTIFY_STATUS_SENT",
    "NotifyError",
    "NotifyOutcome",
    "Notifier",
    "PROBE_KIND_BEDSIDE",
    "PROBE_KIND_NOTIFY",
    "PROBE_KIND_RESPONSIBILITY",
    "PROBE_KINDS",
    "ProbeState",
    "ProbeVerdict",
    "RECORD_OPEN",
    "RECORD_RESPONDED",
    "RECORD_TIMEOUT",
    "SENTINEL_ERROR_CODES",
    "SentinelProbeError",
    "console_link_for",
    "load_escalation_config",
    "notify_message_for",
]
