"""认领租约：谁领的、领到什么时候、最后一次心跳在什么时候。

第七条任务把 claim 从「一把锁」升级成「一份租约」。锁只解决并发——同一链同一
时刻只有一个责任方领得到。**锁不解决宕机**：责任人领了活就断线，锁会永远挂着，
这条链就永远停在他手上：界面上看着「有人在做」，实际没人做，漏环也一直没人
负责。锁不会自己解，得有人来解。

租约补的就是这一段：

* **领的时候写下到期时间**——租约时长**随环节时限取**（这一环多久要走完，
  租约就多久），不另立一套口径，免得「时限一套、租约一套」两把尺子打架；
* **处理中按周期续租**——心跳一次，租约往后推一个周期；续租失败即视为失联；
* **到期没续就回收**——认领自动释放，环节回到「待认领」，同时记一条「责任人
  失联」事件，交给兜底路由接手（第 24 条）；
* **回收与释放都留痕**——前一责任人工号、租约时长、回收原因都写进事件链，
  事后查得到「这一环本来在谁手上、为什么换了人」。

**原责任人不能再写这一环**：租约一回收，原责任人的写入就被拒——棒已经不在
他手上了，他再提交就是替别人签字。

对应源产品客户端 crate 导出面上的两项职责：``pub use client::{AbortCause, …}``
（在途任务可被中止）与 ``pub use transport::ENGINE_CORE_DEAD_SENTINEL``（失联即
告警）；替身节点那侧则是 ``tokio::select!`` 里 **一个协程失联就把它 abort
掉、不让整条流水线陪着它挂住**的写法（``rust/src/mock-engine/src/lib.rs::
run_engine``）。本轮按同一职责划分自实现并自测。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

__all__ = [
    "LEASE_ERROR_CODES",
    "ClaimLease",
    "LeaseError",
    "LeaseOutcome",
    "LeasePolicy",
    "ReclaimRecord",
    "describe_lease",
]


#: 租约层固定错误码：码不随文案变，前端、导出物与审核底稿引用同一张表。
LEASE_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_LEASE_NOT_FOUND": {
        "含义": "这条链当前没有生效的认领租约（还没人领，或已被回收）",
        "处置": "先认领本环再操作；已被回收的按兜底路由重新认领",
    },
    "E_LEASE_NOT_HOLDER": {
        "含义": "当前认领人不是你，不能操作这一环",
        "处置": "以认领记录为准；确有交接需求时走跨班交接或兜底路由",
    },
    "E_LEASE_EXPIRED": {
        "含义": "认领租约已到期未续租，责任人视为失联",
        "处置": "该环已被回收并进入兜底路由；重新认领后再操作",
    },
    "E_LEASE_NOT_RENEWABLE": {
        "含义": "这条链的认领没有租约（历史认领或未启用租约）",
        "处置": "重新认领一次，认领会带上租约",
    },
}


class LeaseError(RuntimeError):
    """租约层的硬失败：没人持租约、持租约的不是你、或租约已过期。

    错误码固定（见 :data:`LEASE_ERROR_CODES`），错误里带字段路径与来源坐标，
    现场能当场翻到「是哪个袋次的哪一环、谁的租约」。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_LEASE_EXPIRED",
        field_path: str = "",
        value: Any = None,
        source: str = "",
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        self.source = source
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        if self.source:
            parts.append(f"来源={self.source}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
            "source": self.source,
        }


@dataclass(frozen=True)
class LeasePolicy:
    """租约口径：租约多长、心跳多久一次。

    * ``default_lease_seconds`` —— 环节时限查不到时的兜底租约；
    * ``min_lease_seconds`` / ``max_lease_seconds`` —— 租约长度的上下限。
      **下限**保证租约不至于短到「来不及反应」；**上限**保证一个超长时限的
      环节不会把租约拉到几小时——那么久才判失联，人早就下班了；
    * ``heartbeat_seconds`` —— 责任方按周期续租的建议周期（界面与告警口径
      都按它给「该续租了」的提示）。

    租约时长**随环节时限取**：``lease_seconds_for(环节时限秒数)``。急救袋次
    走缩短后的时限，租约自然跟着短——急救等不得。
    """

    default_lease_seconds: int = 900
    min_lease_seconds: int = 60
    max_lease_seconds: int = 3600
    heartbeat_seconds: int = 60

    def lease_seconds_for(self, deadline_seconds: int | None) -> int:
        """按环节时限算租约长度（秒）。"""
        if not deadline_seconds or int(deadline_seconds) <= 0:
            return max(1, int(self.default_lease_seconds))
        bounded = max(
            int(self.min_lease_seconds),
            min(int(self.max_lease_seconds), int(deadline_seconds)),
        )
        return bounded

    def to_dict(self) -> dict[str, Any]:
        return {
            "default_lease_seconds": self.default_lease_seconds,
            "min_lease_seconds": self.min_lease_seconds,
            "max_lease_seconds": self.max_lease_seconds,
            "heartbeat_seconds": self.heartbeat_seconds,
        }


@dataclass
class ClaimLease:
    """一份认领租约。

    四个时间点缺一不可：

    * ``claimed_at`` —— 什么时候领的；
    * ``heartbeat_at`` —— 最后一次续租（心跳）在什么时候；
    * ``expires_at`` —— 租约到什么时候；
    * ``renew_count`` —— 续过几次（判断这一环是不是一直在原地打转）。
    """

    bag_no: str
    seq: int
    channel_id: str
    staff_id: str
    dept: str
    lease_seconds: int
    claimed_at: datetime
    heartbeat_at: datetime
    expires_at: datetime
    renew_count: int = 0
    config_version: str = ""
    source_anchor: str = ""

    # -- 状态 -------------------------------------------------------------

    def is_expired(self, at: datetime) -> bool:
        """租约是否已到期。**到点即过期**（含等于），不多给一毫秒。"""
        return at >= self.expires_at

    def remaining_seconds(self, at: datetime) -> int:
        """还剩多少秒。负数表示已过期。"""
        return int((self.expires_at - at).total_seconds())

    def renew(self, at: datetime, *, lease_seconds: int | None = None) -> None:
        """续租：心跳一次，到期时间往后推一个租约周期。"""
        span = int(lease_seconds if lease_seconds is not None else self.lease_seconds)
        self.heartbeat_at = at
        self.expires_at = at + timedelta(seconds=max(1, span))
        self.renew_count += 1

    def to_dict(self, at: datetime | None = None) -> dict[str, Any]:
        moment = at or datetime.now()
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "channel_id": self.channel_id,
            "staff_id": self.staff_id,
            "dept": self.dept,
            "lease_seconds": self.lease_seconds,
            "claimed_at": self.claimed_at.isoformat(sep=" "),
            "heartbeat_at": self.heartbeat_at.isoformat(sep=" "),
            "expires_at": self.expires_at.isoformat(sep=" "),
            "renew_count": self.renew_count,
            "expired": self.is_expired(moment),
            "remaining_seconds": self.remaining_seconds(moment),
            "config_version": self.config_version,
            "source_anchor": self.source_anchor,
        }


@dataclass(frozen=True)
class LeaseOutcome:
    """一次租约动作（续租 / 释放 / 回收）的结论。

    ``lost_contact`` 表示**这一方已经联系不上了**——续租失败且租约已过期时
    为真；调用方据此触发回收与升级。
    """

    action: str
    ok: bool
    bag_no: str
    seq: int = 0
    staff_id: str = ""
    dept: str = ""
    reason: str = ""
    code: str = ""
    lease_seconds: int = 0
    expires_at: datetime | None = None
    renew_count: int = 0
    lost_contact: bool = False
    fallback_required: bool = False
    fallback_reason: str = ""

    @property
    def failed(self) -> bool:
        return not self.ok

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "ok": self.ok,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "staff_id": self.staff_id,
            "dept": self.dept,
            "reason": self.reason,
            "code": self.code,
            "lease_seconds": self.lease_seconds,
            "expires_at": self.expires_at.isoformat(sep=" ") if self.expires_at else None,
            "renew_count": self.renew_count,
            "lost_contact": self.lost_contact,
            "fallback_required": self.fallback_required,
            "fallback_reason": self.fallback_reason,
        }


@dataclass(frozen=True)
class ReclaimRecord:
    """一次租约回收的留痕。

    **回收不静默**：前一责任人工号、租约时长、回收原因都记在这里，事件链里
    落一条同内容的记录。事后问「这一环本来在谁手上、为什么换了人」，答得出来。
    """

    bag_no: str
    seq: int
    stage: str
    channel_id: str
    staff_id: str
    dept: str
    lease_seconds: int
    claimed_at: datetime
    expired_at: datetime
    reclaimed_at: datetime
    reason: str
    code: str = "E_LEASE_EXPIRED"

    @property
    def lost_contact(self) -> bool:
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "channel_id": self.channel_id,
            "staff_id": self.staff_id,
            "dept": self.dept,
            "lease_seconds": self.lease_seconds,
            "claimed_at": self.claimed_at.isoformat(sep=" "),
            "expired_at": self.expired_at.isoformat(sep=" "),
            "reclaimed_at": self.reclaimed_at.isoformat(sep=" "),
            "reason": self.reason,
            "code": self.code,
            "lost_contact": self.lost_contact,
        }


def describe_lease(lease: ClaimLease, *, at: datetime | None = None) -> str:
    """把租约渲染成一句现场能直接念出来的话。"""
    moment = at or datetime.now()
    if lease.is_expired(moment):
        return (
            f"{lease.dept}·{lease.staff_id} 的认领租约已于 "
            f"{lease.expires_at.strftime('%H:%M')} 到期未续，视为失联"
        )
    left = lease.remaining_seconds(moment)
    return (
        f"{lease.dept}·{lease.staff_id} 持本环认领，租约还剩 {left} 秒"
        f"（已续 {lease.renew_count} 次）"
    )
