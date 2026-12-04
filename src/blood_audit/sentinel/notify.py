"""漏环与超时告警出站到院内消息（出站 ⑤）。

**告警要真的进院内工作群，才谈得上「当场报到责任科室」。** 漏环判出来了、
屏上标红了，可责任科室并不盯着别人的受理台——他们看到的仍然是「我这一袋
还没回传」。本模块把这条告警**真的发出去**（院内消息群机器人 webhook），
并且把「发不出去」变成**看得见的事实**：

1. **限频合并**：同一袋次同一环节在时间窗内**只发一条**（窗口大小可配）。
   常驻巡检每分钟跑一次，不合并的话工作群会被同一个漏环刷屏——刷屏的告警
   等于没有告警（真出事时 nobody 会看）。
2. **失败可见**：限频合并、webhook 返回非 2xx、机器人被移出群聊，三种情况
   各给**明确的失败原因与处置动作**，并写进结构化日志。**不静默吞掉**。
3. **失败降级**：连续失败达阈值即把该通道**置哨兵**（复用存活探针的同一份
   口径，见 :mod:`blood_audit.sentinel.probe`），并把这条告警**转投备份
   通道**——主群机器人被踢了，告警还得有人收到。

**窗口只由成功打开**：发送失败**不**打开限频窗口。失败了就该让人看见并重
试；要是「窗口内已发过」把失败也合并掉，那就成了静默丢弃。

**只带坐标不带患者标识**：报文里有袋号、环节、责任科室、责任人工号、时
长与受理台链接——**没有**姓名、没有住院号、连 ``patient_ref`` 都不带（它
是住院号后四位加哈希，带出去等于带出去住院号片段）。

对应源产品客户端 crate 导出面上的**失联即异常**与**协调派发**职责
（``pub use transport::ENGINE_CORE_DEAD_SENTINEL`` 与 ``pub use client::{
CoordinatorMode, …}``——把一件事交出去，不应答就走异常路径；源
``transport.rs`` / ``client.rs`` 本轮未摘录，只作语义参照）：本轮按同一
职责划分自实现并自测——**发出去 → 没人接（通道挂了）→ 置哨兵并转投备份
→ 送达才算数**，四段各自留痕。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any

from ..outbound import (
    CHANNEL_WECOM,
    Deliverer,
    DeliveryOutcome,
    OutboundRequest,
)
from .probe import PROBE_KIND_NOTIFY, LivenessProbe

__all__ = [
    "CHANNEL_NOTIFY_BACKUP",
    "CHANNEL_NOTIFY_PRIMARY",
    "DEFAULT_CONSOLE_BASE_URL",
    "NOTIFY_ERROR_CODES",
    "NOTIFY_STATUS_DIVERTED",
    "NOTIFY_STATUS_FAILED",
    "NOTIFY_STATUS_MERGED",
    "NOTIFY_STATUS_SENT",
    "AlertNotice",
    "NotifyError",
    "NotifyOutcome",
    "Notifier",
    "console_link_for",
    "notify_message_for",
]


#: 主告警通道的身份（院内消息群机器人）。
CHANNEL_NOTIFY_PRIMARY = "CH-NOTIFY-WECOM"
#: 备份通道的身份（备用群机器人）。主通道置哨兵后，告警转投这里。
CHANNEL_NOTIFY_BACKUP = "CH-NOTIFY-BACKUP"

#: 受理台链接的默认基址。院内自建部署用 ``BLOOD_CONSOLE_BASE_URL`` 改。
DEFAULT_CONSOLE_BASE_URL = "http://127.0.0.1:8080/console/"

#: 一次告警出站的四种结局
NOTIFY_STATUS_SENT = "sent"  # 主通道送达
NOTIFY_STATUS_MERGED = "merged"  # 窗口内已发过，本次合并不重发
NOTIFY_STATUS_DIVERTED = "diverted"  # 主通道失败（已置哨兵），转投备份通道送达
NOTIFY_STATUS_FAILED = "failed"  # 告警没发出去

#: 告警出站固定错误码表（码不随文案变，前端与导出物引用同一张表）
NOTIFY_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_NOTIFY_MERGED": {
        "含义": "同一袋次同一环节的告警在限频窗口内已发过，本次合并不重发",
        "处置": "无需处置；窗口大小用 BLOOD_NOTIFY_RATE_LIMIT_SECONDS 调",
    },
    "E_NOTIFY_WEBHOOK_NOT_CONFIGURED": {
        "含义": "院内消息告警地址未配置",
        "处置": "按启动自检提示补齐 WECOM_WEBHOOK 后重启；告警不会凭空发出，也不静默丢弃",
    },
    "E_NOTIFY_BACKUP_NOT_CONFIGURED": {
        "含义": "主告警通道连续失败达阈值已置哨兵，但没配备份通道",
        "处置": "补 BLOOD_NOTIFY_BACKUP_WEBHOOK 指到备用群；在此之前该告警只留在受理台与事件链里",
    },
    "E_NOTIFY_CHANNEL_SENTINEL": {
        "含义": "院内消息通道连续失败达阈值，已置哨兵（告警已转投备份通道）",
        "处置": "请信息科确认机器人是否被移出群聊、地址是否过期；通道恢复后哨兵自动解除",
    },
    "E_NOTIFY_SEND_FAILED": {
        "含义": "院内消息告警发送失败",
        "处置": "按出站失败分类表处置；连续失败达阈值即置哨兵并转投备份通道",
    },
}


class NotifyError(RuntimeError):
    """告警出站层的硬失败（配置非法一类）。

    错误码固定（见 :data:`NOTIFY_ERROR_CODES`），错误里带字段路径——
    错在哪一项配置，现场能当场翻到。
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "E_NOTIFY_SEND_FAILED",
        field_path: str = "",
        value: Any = None,
    ) -> None:
        self.code = code
        self.message = message
        self.field_path = field_path
        self.value = value
        super().__init__(self.render())

    def render(self) -> str:
        parts = [f"[{self.code}] {self.message}"]
        if self.field_path:
            parts.append(f"字段路径={self.field_path}")
        if self.value is not None:
            parts.append(f"实际值={self.value!r}")
        return "；".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "field_path": self.field_path,
            "value": self.value,
        }


# ---------------------------------------------------------------------------
# 告警内容
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AlertNotice:
    """一条要发出去的告警。

    字段与业务口径一一对应：袋号、环节、责任科室、责任人工号、超时或剩余
    时长、时限依据、受理台链接。**没有患者标识**——姓名与住院号不进群消息。

    ``overdue_seconds`` 与 ``remaining_seconds`` 是**互斥**的两件事：已经超
    时的给超时时长，还没超的给剩余时长。两者都给时，超时优先——现场看到
    的必须是「已经晚了多久」。
    """

    bag_no: str
    stage_seq: int
    stage: str
    dept: str
    staff_id: str = ""
    role: str = ""
    overdue_seconds: int = 0
    remaining_seconds: int = 0
    deadline_minutes: int = 0
    due_at: datetime | None = None
    reason: str = ""
    emergency: bool = False
    source_anchor: str = ""
    config_version: str = ""
    console_url: str = ""
    escalation_id: str = ""
    #: 这一环是不是**还在链上**（True）还是**做完了但晚了**（False）。
    still_open: bool = True

    @property
    def key(self) -> tuple[str, int]:
        """限频与去重的键：袋号 + 环节序号。"""
        return (self.bag_no, self.stage_seq)

    @property
    def overdue_minutes(self) -> int:
        return self.overdue_seconds // 60

    @property
    def staff_unassigned(self) -> bool:
        """责任人工号是否还没定（当班人查不到）。"""
        return not self.staff_id.strip()

    def to_dict(self) -> dict[str, Any]:
        return {
            "bag_no": self.bag_no,
            "stage_seq": self.stage_seq,
            "stage": self.stage,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "role": self.role,
            "staff_unassigned": self.staff_unassigned,
            "overdue_seconds": self.overdue_seconds,
            "overdue_minutes": self.overdue_minutes,
            "remaining_seconds": self.remaining_seconds,
            "deadline_minutes": self.deadline_minutes,
            "due_at": self.due_at.isoformat(sep=" ") if self.due_at else "",
            "reason": self.reason,
            "emergency": self.emergency,
            "source_anchor": self.source_anchor,
            "config_version": self.config_version,
            "console_url": self.console_url,
            "escalation_id": self.escalation_id,
            "still_open": self.still_open,
        }


def console_link_for(base_url: str, bag_no: str) -> str:
    """受理台链接：点进去直接落到这一袋。"""
    base = (base_url or "").strip() or DEFAULT_CONSOLE_BASE_URL
    if not base.endswith("/"):
        base += "/"
    return f"{base}?bag_no={bag_no}"


def notify_message_for(notice: AlertNotice) -> str:
    """告警正文（人读，群里一眼看懂）。

    顺序按「现场先要知道什么」排：**哪一袋 → 哪一环 → 晚了多久 → 该找谁 →
    去哪儿看**。链接放最后——它是动作，不是结论。
    """
    head = "【临床用血审核】"
    if notice.emergency:
        head += "【急救】"
    lines = [f"{head}{notice.bag_no} · {notice.stage}"]

    if notice.overdue_seconds > 0:
        tail = f"（时限 {notice.deadline_minutes} 分钟）" if notice.deadline_minutes else ""
        state = (
            "还在链上，已超时" if notice.still_open else "已完成，但完成时刻晚于时限"
        )
        lines.append(f"{state} {notice.overdue_minutes} 分钟{tail}")
    elif notice.remaining_seconds > 0:
        lines.append(f"距时限还剩 {notice.remaining_seconds // 60} 分钟")
    elif notice.deadline_minutes:
        lines.append(f"已到时限（时限 {notice.deadline_minutes} 分钟）")
    else:
        lines.append("已到时限")

    owner = f"{notice.dept}·{notice.staff_id}" if notice.staff_id else notice.dept
    if owner:
        suffix = "（当班人未定，归属到科室）" if notice.staff_unassigned else ""
        lines.append(f"责任方：{owner}{suffix}")
    if notice.reason:
        lines.append(f"事由：{notice.reason}")
    if notice.console_url:
        lines.append(f"受理台：{notice.console_url}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class NotifyOutcome:
    """一次告警出站的结论。

    ``status`` 四档：

    * ``sent`` —— 主通道送达；
    * ``merged`` —— 窗口内已发过，本次**合并不重发**（计数 +1）；
    * ``diverted`` —— 主通道失败（已置哨兵），告警**转投备份通道**并送达；
    * ``failed`` —— 告警**没发出去**（主通道失败且备份也没配 / 也没送达）。

    ``delivered`` 与 ``ok`` 分开：**``delivered`` 说的是「责任科室有没有可能
    收到」**——合并掉的告警 ``ok=True`` 但 ``delivered=False``（这一条早发
    过了，人已经知道），失败转投备份成功的 ``delivered=True``。
    """

    status: str
    bag_no: str
    stage_seq: int
    stage: str
    dept: str
    channel_id: str = ""
    ok: bool = False
    delivered: bool = False
    code: str = ""
    reason: str = ""
    disposition: str = ""
    status_code: int = 0
    request_id: str = ""
    elapsed_ms: float = 0.0
    #: 窗口内被合并掉的次数（累计）。
    merged_count: int = 0
    #: 该通道**连续**失败次数（探针记账）。
    failure_count: int = 0
    #: 该通道是否已置哨兵。
    sentinel: bool = False
    #: 转投到了哪条通道（空串 = 没转投）。
    diverted_to: str = ""
    #: 主通道的失败码与原因（转投备份时，主通道的失败原因不能丢）。
    primary_code: str = ""
    primary_reason: str = ""
    at: datetime | None = None

    @property
    def sent(self) -> bool:
        """告警是否真的出去了（含转投备份送达）。"""
        return self.delivered

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "bag_no": self.bag_no,
            "stage_seq": self.stage_seq,
            "stage": self.stage,
            "dept": self.dept,
            "channel_id": self.channel_id,
            "ok": self.ok,
            "delivered": self.delivered,
            "code": self.code,
            "reason": self.reason,
            "disposition": self.disposition,
            "status_code": self.status_code,
            "request_id": self.request_id,
            "elapsed_ms": self.elapsed_ms,
            "merged_count": self.merged_count,
            "failure_count": self.failure_count,
            "sentinel": self.sentinel,
            "diverted_to": self.diverted_to,
            "primary_code": self.primary_code,
            "primary_reason": self.primary_reason,
            "at": self.at.isoformat(sep=" ") if self.at else "",
        }


@dataclass
class _WindowState:
    """一条告警键的限频状态（**只由成功打开窗口**）。"""

    last_sent_at: datetime | None = None
    sent_count: int = 0
    merged_count: int = 0


# ---------------------------------------------------------------------------
# 告警出站客户端
# ---------------------------------------------------------------------------


class Notifier:
    """漏环与超时告警的出站客户端。

    参数
    ----
    deliverer:
        出站投递口（复用 :mod:`blood_audit.outbound` 的失败分类与固定错误码）。
    webhook_url:
        主通道地址（``WECOM_WEBHOOK``）。**本模块不读环境变量**，凭据由调用
        方读出来传进来——源码里一个凭据字面量都不留。
    backup_webhook_url:
        备份通道地址（``BLOOD_NOTIFY_BACKUP_WEBHOOK``，可选）。主通道连续
        失败达阈值时，告警转投这里。
    window_seconds:
        限频窗口（秒）。同一袋次同一环节在窗口内只发一条。默认 300 秒。
    failure_threshold:
        连续失败多少次把通道**置哨兵**（并转投备份通道）。默认 3 次。
    probe:
        存活探针。接上后**探针状态与哨兵标记是同一份口径**——探针置哨兵 →
        通道标红；探针恢复 → 哨兵自动解除。未接入时按 ``failure_threshold``
        现造一条。
    console_base_url:
        受理台链接基址（告警里的「点这儿去看这条链」）。
    log_path:
        结构化日志路径（JSON 行）。**不写日志等于失败不可见**——三种失败
        情形都要在这里留痕。
    """

    def __init__(
        self,
        deliverer: Deliverer,
        webhook_url: str,
        *,
        backup_webhook_url: str = "",
        window_seconds: int = 300,
        failure_threshold: int = 3,
        probe: LivenessProbe | None = None,
        console_base_url: str = DEFAULT_CONSOLE_BASE_URL,
        log_path: Path | str | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._deliverer = deliverer
        self._webhook_url = (webhook_url or "").strip()
        self._backup_webhook_url = (backup_webhook_url or "").strip()
        self._window_seconds = max(1, int(window_seconds))
        # 探针是「连续失败几次置哨兵」这份口径的**唯一真源**：接上探针时以
        # 探针的阈值为准，没接才按传入的 ``failure_threshold`` 现造一条。
        self._probe = probe or LivenessProbe(threshold=max(1, int(failure_threshold)))
        self._console_base_url = console_base_url or DEFAULT_CONSOLE_BASE_URL
        self._log_path = Path(log_path) if log_path else None
        self._timeout = timeout_seconds
        self._windows: dict[tuple[str, int], _WindowState] = {}
        self._records: list[NotifyOutcome] = []
        self._lock = threading.RLock()

    # -- 只读视图 ---------------------------------------------------------

    @property
    def webhook_url(self) -> str:
        return self._webhook_url

    @property
    def backup_webhook_url(self) -> str:
        return self._backup_webhook_url

    @property
    def window_seconds(self) -> int:
        return self._window_seconds

    @property
    def failure_threshold(self) -> int:
        """连续失败多少次置哨兵（**以探针的阈值为准**）。"""
        return self._probe.threshold

    @property
    def probe(self) -> LivenessProbe:
        return self._probe

    @property
    def configured(self) -> bool:
        """主通道配了没有。**没配不是「坏了」**，是还没启用。"""
        return bool(self._webhook_url)

    def records(self) -> list[NotifyOutcome]:
        """告警出站台账（**只增不改**）。"""
        with self._lock:
            return list(self._records)

    def stats(self) -> dict[str, Any]:
        """告警出站台账总览（受理台接口与运行摘要读这一份）。"""
        with self._lock:
            records = list(self._records)
            windows = {
                f"{key[0]}#{key[1]}": {
                    "sent_count": state.sent_count,
                    "merged_count": state.merged_count,
                    "last_sent_at": (
                        state.last_sent_at.isoformat(sep=" ")
                        if state.last_sent_at
                        else ""
                    ),
                }
                for key, state in sorted(self._windows.items())
            }
        primary = self._probe.state(CHANNEL_NOTIFY_PRIMARY)
        backup = self._probe.state(CHANNEL_NOTIFY_BACKUP)
        return {
            "window_seconds": self._window_seconds,
            "failure_threshold": self.failure_threshold,
            "primary_configured": bool(self._webhook_url),
            "backup_configured": bool(self._backup_webhook_url),
            "total": len(records),
            "sent": len([r for r in records if r.status == NOTIFY_STATUS_SENT]),
            "merged": len([r for r in records if r.status == NOTIFY_STATUS_MERGED]),
            "diverted": len([r for r in records if r.status == NOTIFY_STATUS_DIVERTED]),
            "failed": len([r for r in records if r.status == NOTIFY_STATUS_FAILED]),
            "primary": primary.to_dict() if primary else {},
            "backup": backup.to_dict() if backup else {},
            "windows": windows,
            "records": [record.to_dict() for record in records],
        }

    # -- 主入口 ------------------------------------------------------------

    def notify(self, notice: AlertNotice, *, at: datetime | None = None) -> NotifyOutcome:
        """把一条告警发出去（必要时合并 / 转投备份）。

        四种结局见 :class:`NotifyOutcome`。**任何一种都不静默**：合并、失败
        与转投都留痕（台账 + 结构化日志 + 事件链）。
        """
        moment = at or datetime.now()
        prepared = notice
        if not prepared.console_url:
            prepared = replace(
                prepared,
                console_url=console_link_for(self._console_base_url, prepared.bag_no),
            )

        merged = self._try_merge(prepared, moment)
        if merged is not None:
            return merged
        return self._send(prepared, moment)

    # -- 内部件 ------------------------------------------------------------

    def _try_merge(
        self, notice: AlertNotice, moment: datetime
    ) -> NotifyOutcome | None:
        """窗口内的重复告警**合并**：不发，但计数 +1 且写日志。

        窗口**只由成功打开**——发送失败不打开窗口（失败必须让人看见并重试，
        不能被「窗口内已发过」合并掉）。
        """
        with self._lock:
            state = self._windows.setdefault(notice.key, _WindowState())
            if state.last_sent_at is None:
                return None
            elapsed = (moment - state.last_sent_at).total_seconds()
            if elapsed >= self._window_seconds:
                return None
            state.merged_count += 1
            merged_count = state.merged_count
        outcome = NotifyOutcome(
            status=NOTIFY_STATUS_MERGED,
            bag_no=notice.bag_no,
            stage_seq=notice.stage_seq,
            stage=notice.stage,
            dept=notice.dept,
            channel_id=CHANNEL_NOTIFY_PRIMARY,
            ok=True,
            delivered=False,
            code="E_NOTIFY_MERGED",
            reason=(
                f"限频窗口内已发过这条告警（{int(elapsed)} 秒前发的，"
                f"窗口 {self._window_seconds} 秒），本次合并不重发"
            ),
            disposition=NOTIFY_ERROR_CODES["E_NOTIFY_MERGED"]["处置"],
            merged_count=merged_count,
            at=moment,
        )
        self._record(outcome)
        self._log("notify.merged", outcome=outcome, notice=notice)
        return outcome

    def _send(self, notice: AlertNotice, moment: datetime) -> NotifyOutcome:
        """真发一次，并给出结论。"""
        if not self._webhook_url:
            outcome = NotifyOutcome(
                status=NOTIFY_STATUS_FAILED,
                bag_no=notice.bag_no,
                stage_seq=notice.stage_seq,
                stage=notice.stage,
                dept=notice.dept,
                channel_id=CHANNEL_NOTIFY_PRIMARY,
                ok=False,
                delivered=False,
                code="E_NOTIFY_WEBHOOK_NOT_CONFIGURED",
                reason="院内消息告警地址未配置，这条告警没有发出去",
                disposition=NOTIFY_ERROR_CODES["E_NOTIFY_WEBHOOK_NOT_CONFIGURED"]["处置"],
                at=moment,
            )
            self._record(outcome)
            self._log("notify.failed", outcome=outcome, notice=notice)
            return outcome

        delivery = self._deliverer.deliver(
            self._build_request(notice, self._webhook_url, moment)
        )
        if delivery.ok:
            return self._on_sent(notice, delivery, moment)
        return self._on_failed(notice, delivery, moment)

    def _on_sent(
        self, notice: AlertNotice, delivery: DeliveryOutcome, moment: datetime
    ) -> NotifyOutcome:
        """送达：开限频窗口、探针记成功。"""
        verdict = self._probe.report(
            CHANNEL_NOTIFY_PRIMARY,
            True,
            at=moment,
            reason="告警已送达院内消息群",
            kind=PROBE_KIND_NOTIFY,
        )
        with self._lock:
            state = self._windows.setdefault(notice.key, _WindowState())
            state.last_sent_at = moment
            state.sent_count += 1
        outcome = NotifyOutcome(
            status=NOTIFY_STATUS_SENT,
            bag_no=notice.bag_no,
            stage_seq=notice.stage_seq,
            stage=notice.stage,
            dept=notice.dept,
            channel_id=CHANNEL_NOTIFY_PRIMARY,
            ok=True,
            delivered=True,
            code="",
            reason=f"已送达院内消息群（{delivery.status_code}）",
            disposition="无需处置",
            status_code=delivery.status_code,
            request_id=delivery.request_id,
            elapsed_ms=delivery.elapsed_ms,
            failure_count=verdict.failure_count,
            sentinel=verdict.sentinel,
            at=moment,
        )
        self._record(outcome)
        self._log("notify.sent", outcome=outcome, notice=notice)
        return outcome

    def _on_failed(
        self, notice: AlertNotice, delivery: DeliveryOutcome, moment: datetime
    ) -> NotifyOutcome:
        """失败：给出明确原因，必要时置哨兵并转投备份通道。"""
        failure = delivery.failure
        code = failure.code if failure is not None else "E_NOTIFY_SEND_FAILED"
        reason = failure.reason if failure is not None else "院内消息告警发送失败"
        disposition = (
            failure.disposition
            if failure is not None
            else NOTIFY_ERROR_CODES["E_NOTIFY_SEND_FAILED"]["处置"]
        )
        verdict = self._probe.report(
            CHANNEL_NOTIFY_PRIMARY,
            False,
            at=moment,
            reason=reason,
            kind=PROBE_KIND_NOTIFY,
        )

        if not verdict.sentinel:
            outcome = NotifyOutcome(
                status=NOTIFY_STATUS_FAILED,
                bag_no=notice.bag_no,
                stage_seq=notice.stage_seq,
                stage=notice.stage,
                dept=notice.dept,
                channel_id=CHANNEL_NOTIFY_PRIMARY,
                ok=False,
                delivered=False,
                code=code,
                reason=reason,
                disposition=disposition,
                status_code=delivery.status_code,
                request_id=delivery.request_id,
                elapsed_ms=delivery.elapsed_ms,
                failure_count=verdict.failure_count,
                sentinel=False,
                at=moment,
            )
            self._record(outcome)
            self._log("notify.failed", outcome=outcome, notice=notice)
            return outcome

        # **连续失败达阈值 → 通道置哨兵**（探针已翻转状态），告警转投备份通道。
        if not self._backup_webhook_url:
            outcome = NotifyOutcome(
                status=NOTIFY_STATUS_FAILED,
                bag_no=notice.bag_no,
                stage_seq=notice.stage_seq,
                stage=notice.stage,
                dept=notice.dept,
                channel_id=CHANNEL_NOTIFY_PRIMARY,
                ok=False,
                delivered=False,
                code="E_NOTIFY_BACKUP_NOT_CONFIGURED",
                reason=(
                    f"主通道连续失败 {verdict.failure_count} 次已置哨兵（{code}）："
                    f"{reason}；未配置备份通道，这条告警没有发出去"
                ),
                disposition=NOTIFY_ERROR_CODES["E_NOTIFY_BACKUP_NOT_CONFIGURED"]["处置"],
                status_code=delivery.status_code,
                request_id=delivery.request_id,
                elapsed_ms=delivery.elapsed_ms,
                failure_count=verdict.failure_count,
                sentinel=True,
                primary_code=code,
                primary_reason=reason,
                at=moment,
            )
            self._record(outcome)
            self._log("notify.failed", outcome=outcome, notice=notice)
            return outcome

        backup = self._deliverer.deliver(
            self._build_request(notice, self._backup_webhook_url, moment)
        )
        if backup.ok:
            self._probe.report(
                CHANNEL_NOTIFY_BACKUP,
                True,
                at=moment,
                reason="备份通道告警已送达",
                kind=PROBE_KIND_NOTIFY,
            )
            outcome = NotifyOutcome(
                status=NOTIFY_STATUS_DIVERTED,
                bag_no=notice.bag_no,
                stage_seq=notice.stage_seq,
                stage=notice.stage,
                dept=notice.dept,
                channel_id=CHANNEL_NOTIFY_BACKUP,
                ok=True,
                delivered=True,
                code="E_NOTIFY_CHANNEL_SENTINEL",
                reason=(
                    f"主通道连续失败 {verdict.failure_count} 次已置哨兵（{code}）："
                    f"{reason}；已转投备份通道并送达"
                ),
                disposition=NOTIFY_ERROR_CODES["E_NOTIFY_CHANNEL_SENTINEL"]["处置"],
                status_code=backup.status_code,
                request_id=backup.request_id,
                elapsed_ms=backup.elapsed_ms,
                failure_count=verdict.failure_count,
                sentinel=True,
                diverted_to=CHANNEL_NOTIFY_BACKUP,
                primary_code=code,
                primary_reason=reason,
                at=moment,
            )
        else:
            backup_failure = backup.failure
            backup_code = (
                backup_failure.code if backup_failure is not None else "E_NOTIFY_SEND_FAILED"
            )
            backup_reason = (
                backup_failure.reason
                if backup_failure is not None
                else "备份通道告警发送失败"
            )
            self._probe.report(
                CHANNEL_NOTIFY_BACKUP,
                False,
                at=moment,
                reason=backup_reason,
                kind=PROBE_KIND_NOTIFY,
            )
            outcome = NotifyOutcome(
                status=NOTIFY_STATUS_FAILED,
                bag_no=notice.bag_no,
                stage_seq=notice.stage_seq,
                stage=notice.stage,
                dept=notice.dept,
                channel_id=CHANNEL_NOTIFY_BACKUP,
                ok=False,
                delivered=False,
                code=backup_code,
                reason=(
                    f"主通道失败（{code}）：{reason}；转投备份通道也失败"
                    f"（{backup_code}）：{backup_reason}"
                ),
                disposition=(
                    backup_failure.disposition
                    if backup_failure is not None
                    else NOTIFY_ERROR_CODES["E_NOTIFY_SEND_FAILED"]["处置"]
                ),
                status_code=backup.status_code,
                request_id=backup.request_id,
                elapsed_ms=backup.elapsed_ms,
                failure_count=verdict.failure_count,
                sentinel=True,
                diverted_to=CHANNEL_NOTIFY_BACKUP,
                primary_code=code,
                primary_reason=reason,
                at=moment,
            )
        self._record(outcome)
        self._log(
            "notify.diverted" if outcome.delivered else "notify.failed",
            outcome=outcome,
            notice=notice,
        )
        return outcome

    def _build_request(
        self, notice: AlertNotice, webhook_url: str, moment: datetime
    ) -> OutboundRequest:
        """拼出告警报文。

        报文形态按院内消息群机器人的 ``msgtype=text`` 约定：正文只有袋号、
        环节、责任科室、责任人工号、时长与受理台链接——**没有患者标识**。
        """
        return OutboundRequest(
            # 通道名必须是 wecom：出站失败分类按通道区分——同一个 404，
            # 在 webhook 上是「机器人被移出群聊」，处置动作完全不同。
            channel=CHANNEL_WECOM,
            url=webhook_url,
            method="POST",
            headers={"Content-Type": "application/json"},
            body={
                "msgtype": "text",
                "text": {"content": notify_message_for(notice)},
            },
            idempotency_key=f"notify:{notice.bag_no}:{notice.stage_seq}",
            timeout_seconds=self._timeout,
        )

    def _record(self, outcome: NotifyOutcome) -> None:
        with self._lock:
            self._records.append(outcome)

    def _log(
        self, event: str, *, outcome: NotifyOutcome, notice: AlertNotice
    ) -> None:
        """写一条结构化日志（字段走白名单，值过脱敏器）。

        **三种失败情形都要留痕**：限频合并、非 2xx、机器人被移除。没配日志
        路径时不落盘——台账与事件链仍然有记录，运维换个路径就能补上。
        """
        if self._log_path is None:
            return
        from ..ingest.redact import write_log_line

        write_log_line(
            self._log_path,
            event,
            bag_no=notice.bag_no,
            stage=notice.stage,
            dept=notice.dept,
            staff_id=notice.staff_id,
            code=outcome.code,
            reason=outcome.reason,
            channel_id=outcome.channel_id,
            status_code=outcome.status_code,
            count=outcome.merged_count,
            request_id=outcome.request_id,
        )
