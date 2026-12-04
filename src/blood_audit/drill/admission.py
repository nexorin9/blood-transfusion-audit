"""前置准入闸门与急救优先队列。

**源产品主路径**（对应 ``github_ref/vllm/vllm/engine/protocol.py::EngineClient.check_admission``）：

源产品在**响应还没开始之前**先做一次准入检查——超过队列上限就先拒，而且这次
拒绝**能带 HTTP 状态码**（注释里写明：一旦流式响应开始了就带不了了）。关键
不是「拒绝」，而是「**在开始之前**拒」，这样超载这件事能第一时间告诉调用方，
而不是让请求躺在队列里等到超时。

本产品把同一件事落到输血科：在途袋次是有上限的，超了就要**先拒收并说清原因**
（当前在途数、上限是多少、接下来怎么办），而不是让申请静静躺在队列里等。
急救用血另走优先队列——依据 R3：国卫医发〔2018〕8号 十七（二）3「医疗机构
应当完善急救用血管理制度和流程，保障急救治疗需要」。

**急救标志口径属经验推断（待确认）**：本模块只做行为分流（插队、缩短时限、
豁免前置审批），**不产出判定结论**，也不进金标准对拍。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

from ..chain.machine import StageConfig

__all__ = [
    "ADMISSION_POLICY_VERSION",
    "CAPACITY_BASIS",
    "E_ADMISSION_CAPACITY_EXCEEDED",
    "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED",
    "EMERGENCY_CAPACITY_BASIS",
    "EMERGENCY_EXEMPTION_BASIS",
    "AdmissionDecision",
    "AdmissionGate",
    "AdmissionPolicy",
    "AdmissionRejection",
    "AdmissionRejectionLedger",
    "AdmissionRequest",
]

#: 常规在途袋次超上限
E_ADMISSION_CAPACITY_EXCEEDED = "E_ADMISSION_CAPACITY_EXCEEDED"
#: 急救在途袋次超急救额度
E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED = "E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED"

#: 急救豁免前置审批的依据（留痕用，不留空白）
EMERGENCY_EXEMPTION_BASIS = (
    "国卫医发〔2018〕8号 十七（二）3 医疗机构应当完善急救用血管理制度和流程，"
    "保障急救治疗需要"
)

#: 准入口径版本。拒绝记录要能说清「当时按哪一版口径拒的」——上限会调，
#: 只记「超限」不记「按哪一版」，事后没法解释。
ADMISSION_POLICY_VERSION = "admission-2026.12.03-1"

#: 常规在途上限的依据。**这是院内运营口径，不是国家规范条款**——国家规范
#: 没有规定「在途袋次上限是几条」，那是输血科按承接能力自己定的。因此这里
#: 如实写「院内运营口径」，不假借规范撑腰。
CAPACITY_BASIS = (
    "院内运营口径：输血科在途袋次承接上限 {limit} 条"
    "（口径版本 {version}，上限由 BLOOD_ADMISSION_CAPACITY 配置）"
)

#: 急救额度的依据（同上，院内运营口径）
EMERGENCY_CAPACITY_BASIS = (
    "院内运营口径：急救在途袋次急救额度 {limit} 条"
    "（口径版本 {version}，额度由 BLOOD_EMERGENCY_CAPACITY 配置）"
)



@dataclass(frozen=True)
class AdmissionPolicy:
    """输血科的承接能力口径。

    * ``capacity`` —— **常规**在途袋次上限。常规申请到这个数就被拒收。
    * ``emergency_capacity`` —— **急救**在途袋次上限。急救有独立额度，
      插在常规前面，不占常规额度。

    两个上限分开，是为了让「急救优先」有一句能说清的话：急救不是无限插队，
    它有自己的天花板；天花板到了也得有人拍板，不能靠系统默默消化。
    """

    capacity: int = 200
    emergency_capacity: int = 60
    #: 口径版本。拒绝记录里要写清「按哪一版口径拒的」。
    version: str = ADMISSION_POLICY_VERSION

    def __post_init__(self) -> None:
        if self.capacity <= 0:
            raise ValueError(f"常规在途上限必须为正整数，实得 {self.capacity}")
        if self.emergency_capacity <= 0:
            raise ValueError(f"急救在途上限必须为正整数，实得 {self.emergency_capacity}")

    @classmethod
    def from_settings(cls, settings: Any) -> "AdmissionPolicy":
        """从配置层取值（三个键都是**运营口径**，不是凭据）。

        取 ``Settings`` 上的属性而不是凭据表里的键——``BLOOD_ADMISSION_CAPACITY``
        这类运营口径不进凭据位表（凭据位只放令牌、口令、地址）。
        """
        return cls(
            capacity=int(getattr(settings, "admission_capacity", 200) or 200),
            emergency_capacity=int(
                getattr(settings, "emergency_capacity", 60) or 60
            ),
            version=str(
                getattr(settings, "admission_policy_version", "")
                or ADMISSION_POLICY_VERSION
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "capacity": self.capacity,
            "emergency_capacity": self.emergency_capacity,
            "version": self.version,
        }


@dataclass(frozen=True)
class AdmissionRequest:
    """准入入参：袋号 + 申请单号 + 科室 + 优先级 + 急救标志。

    受理台与演练喂给闸门的是**同一个类型**——闸门在生产与演练上跑的是同一段
    代码，演练跑通了不代表生产能放行，但生产放行了演练也一定放行。
    """

    bag_no: str
    request_no: str = ""
    requesting_dept: str = ""
    priority: str = "常规"
    emergency: bool = False

    @property
    def is_emergency(self) -> bool:
        if self.emergency:
            return True
        return self.priority.strip() in {"急救", "紧急"}


@dataclass(frozen=True)
class AdmissionDecision:
    """一次准入的结论。

    被拒时 ``admitted`` 为假，但 ``reason`` 里必须写清：**当前在途多少、
    上限多少、接下来找谁**——现场最怕的是只回一句「繁忙」。

    ``basis`` 是**依据**：被拒时写清「按哪一版口径、上限多少」；受理时写清
    「在途多少未达上限多少」。这条依据会跟着拒绝记录一起落库，事后解释
    「这条为什么没进来」靠它。
    """

    admitted: bool
    code: str
    reason: str
    bag_no: str = ""
    request_no: str = ""
    requesting_dept: str = ""
    priority: str = "常规"
    emergency: bool = False
    in_flight: int = 0
    emergency_in_flight: int = 0
    capacity: int = 0
    limit: int = 0
    queue_position: int = 0
    deadline_minutes: int = 0
    exemption_basis: str = ""
    #: 判定依据（院内运营口径 + 口径版本）
    basis: str = ""
    #: 口径版本
    policy_version: str = ADMISSION_POLICY_VERSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "admitted": self.admitted,
            "code": self.code,
            "reason": self.reason,
            "bag_no": self.bag_no,
            "request_no": self.request_no,
            "requesting_dept": self.requesting_dept,
            "priority": self.priority,
            "emergency": self.emergency,
            "in_flight": self.in_flight,
            "emergency_in_flight": self.emergency_in_flight,
            "capacity": self.capacity,
            "limit": self.limit,
            "queue_position": self.queue_position,
            "deadline_minutes": self.deadline_minutes,
            "exemption_basis": self.exemption_basis,
            "basis": self.basis,
            "policy_version": self.policy_version,
        }


@dataclass(frozen=True)
class AdmissionRejection:
    """一次拒收的**可复核凭据**。

    拒收这件事发生在受理台之外（临床在科室打电话、护士在床旁回传），
    事后总有人问「这条为什么没进来」。这本凭据就是答案：**依据**（按哪一版
    口径、上限多少）、**当时的在途数**、**被拒的袋号**，三样齐全。

    **只增不改**：台账里的记录一经写入就不改，需要更正就再记一条。
    """

    rejection_no: str
    at: datetime
    code: str
    reason: str
    basis: str
    bag_no: str
    request_no: str
    requesting_dept: str
    priority: str
    emergency: bool
    in_flight: int
    emergency_in_flight: int
    limit: int
    capacity: int
    policy_version: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "rejection_no": self.rejection_no,
            "at": self.at.isoformat(sep=" "),
            "code": self.code,
            "reason": self.reason,
            "basis": self.basis,
            "bag_no": self.bag_no,
            "request_no": self.request_no,
            "requesting_dept": self.requesting_dept,
            "priority": self.priority,
            "emergency": self.emergency,
            "in_flight": self.in_flight,
            "emergency_in_flight": self.emergency_in_flight,
            "limit": self.limit,
            "capacity": self.capacity,
            "policy_version": self.policy_version,
        }


class AdmissionRejectionLedger:
    """拒绝台账：只增不改。

    受理台里这份账**落库**（表 ``admission_rejection``），演练里留在内存——
    两种形态共用同一个类，演练跑通了不代表生产能放行，但台账口径只有一份。

    参数
    ----
    sink:
        可选的落库钩子，签名 ``(AdmissionRejection) -> None``。受理台不用它
        （受理路径要把台账行与事件写在**同一个事务**里），由调用方拿返回的
        记录自己去落。
    version:
        口径版本。
    """

    def __init__(
        self,
        *,
        sink: Callable[[AdmissionRejection], None] | None = None,
        version: str = ADMISSION_POLICY_VERSION,
    ) -> None:
        self._records: list[AdmissionRejection] = []
        self._sink = sink
        self._version = version
        self._seq = 0
        self._lock = threading.RLock()

    @property
    def version(self) -> str:
        return self._version

    def record(
        self,
        decision: AdmissionDecision,
        *,
        at: datetime | None = None,
    ) -> AdmissionRejection:
        """登记一次拒收，返回这条凭据。"""
        if decision.admitted:
            raise ValueError("只有被拒的申请才登记拒绝台账")
        moment = at or datetime.now()
        with self._lock:
            self._seq += 1
            rejection_no = f"ADJ-{moment.strftime('%Y%m%d')}-{self._seq:04d}"
            record = AdmissionRejection(
                rejection_no=rejection_no,
                at=moment,
                code=decision.code,
                reason=decision.reason,
                basis=decision.basis,
                bag_no=decision.bag_no,
                request_no=decision.request_no,
                requesting_dept=decision.requesting_dept,
                priority=decision.priority,
                emergency=decision.emergency,
                in_flight=decision.in_flight,
                emergency_in_flight=decision.emergency_in_flight,
                limit=decision.limit,
                capacity=decision.capacity,
                policy_version=decision.policy_version or self._version,
            )
            self._records.append(record)
        if self._sink is not None:
            self._sink(record)
        return record

    def records(
        self,
        *,
        limit: int = 100,
        emergency_only: bool = False,
        bag_no: str = "",
    ) -> list[AdmissionRejection]:
        """台账（最近的在前）。"""
        with self._lock:
            items = list(self._records)
        if emergency_only:
            items = [item for item in items if item.emergency]
        if bag_no:
            items = [item for item in items if item.bag_no == bag_no]
        items.reverse()
        if limit > 0:
            items = items[:limit]
        return items

    def count(self) -> int:
        with self._lock:
            return len(self._records)



@dataclass
class _QueueEntry:
    bag_no: str
    emergency: bool
    admitted_at: datetime


class AdmissionGate:
    """在途准入闸门 + 急救优先队列。

    参数
    ----
    policy:
        承接能力口径。
    in_flight_provider:
        取当前在途袋次数的钩子，签名 ``() -> int``。受理台把它接到袋链状态表
        的在途计数上；演练里接自己的计数。不给就按 0 算（闸门不拦）。
    config:
        九环节版本化配置。急救袋次的**缩短时限**从这里取（各环的
        ``emergency_deadline_minutes``），本模块不自己另编一套时限。
    """

    def __init__(
        self,
        policy: AdmissionPolicy | None = None,
        *,
        in_flight_provider: Callable[[], int] | None = None,
        config: StageConfig | None = None,
        ledger: AdmissionRejectionLedger | None = None,
    ) -> None:
        self._policy = policy or AdmissionPolicy()
        self._provider = in_flight_provider or (lambda: 0)
        self._config = config
        self._ledger = ledger or AdmissionRejectionLedger(
            version=self._policy.version
        )
        self._queue: list[_QueueEntry] = []
        self._emergency_in_flight = 0
        self._lock = threading.RLock()

    @property
    def ledger(self) -> AdmissionRejectionLedger:
        """拒绝台账（只增不改）。"""
        return self._ledger

    def record_rejection(
        self,
        decision: AdmissionDecision,
        *,
        at: datetime | None = None,
    ) -> AdmissionRejection:
        """把一次拒收登记进台账，返回那条可复核凭据。"""
        return self._ledger.record(decision, at=at)

    def queue_snapshot(self) -> list[dict[str, Any]]:
        """队列快照（**急救在前**）：位次、袋号、是否急救、入队时刻。

        「插到队首」这件事要能被复核：不能只靠一句「它优先了」，得能列出
        队列里每个人的位次。
        """
        with self._lock:
            return [
                {
                    "position": index,
                    "bag_no": entry.bag_no,
                    "emergency": entry.emergency,
                    "admitted_at": entry.admitted_at.isoformat(sep=" "),
                }
                for index, entry in enumerate(self._queue, start=1)
            ]


    # -- 只读视图 ---------------------------------------------------------

    @property
    def policy(self) -> AdmissionPolicy:
        return self._policy

    def in_flight(self) -> int:
        """当前在途袋次数（由外部钩子给出，闸门自己不数）。"""
        return int(self._provider())

    def emergency_in_flight(self) -> int:
        with self._lock:
            return self._emergency_in_flight

    def queued(self) -> list[str]:
        """队列里的袋号（急救在前）。"""
        with self._lock:
            return [entry.bag_no for entry in self._queue]

    def position(self, bag_no: str) -> int:
        """袋次在队列里的位次（1 起）。不在队列里返回 0。"""
        with self._lock:
            for index, entry in enumerate(self._queue, start=1):
                if entry.bag_no == bag_no:
                    return index
        return 0

    # -- 准入 -------------------------------------------------------------

    def check_admission(
        self,
        request: Any,
        *,
        at: datetime | None = None,
    ) -> AdmissionDecision:
        """受理前的准入检查（对应源产品的 ``check_admission``）。

        * 常规申请：在途数达到上限就**先拒收**，并写清当前在途数与上限；
        * 急救申请：插到队首，走自己的急救额度；额度内一律受理。
        """
        moment = at or datetime.now()
        bag_no = str(getattr(request, "bag_no", "") or "")
        request_no = str(getattr(request, "request_no", "") or "")
        dept = str(getattr(request, "requesting_dept", "") or "")
        priority = str(getattr(request, "priority", "") or "常规")
        emergency = bool(getattr(request, "is_emergency", False))
        in_flight = self.in_flight()

        if emergency:
            limit = self._policy.emergency_capacity
            emergency_in_flight = self.emergency_in_flight()
            if emergency_in_flight >= limit:
                return AdmissionDecision(
                    admitted=False,
                    code=E_ADMISSION_EMERGENCY_CAPACITY_EXCEEDED,
                    reason=(
                        f"急救在途袋次已达 {emergency_in_flight} 条"
                        f"（急救额度 {limit} 条），本次急救申请先拒收；"
                        "请立即联系输血科值班岗与医务科协调承接"
                    ),
                    bag_no=bag_no,
                    request_no=request_no,
                    requesting_dept=dept,
                    priority=priority,
                    emergency=True,
                    in_flight=in_flight,
                    emergency_in_flight=emergency_in_flight,
                    capacity=self._policy.capacity,
                    limit=limit,
                    basis=EMERGENCY_CAPACITY_BASIS.format(
                        limit=limit, version=self._policy.version
                    ),
                    policy_version=self._policy.version,
                )
        else:
            limit = self._policy.capacity
            if in_flight >= limit:
                return AdmissionDecision(
                    admitted=False,
                    code=E_ADMISSION_CAPACITY_EXCEEDED,
                    reason=(
                        f"输血科在途袋次已达 {in_flight} 条（上限 {limit} 条），"
                        "本次申请先拒收；请与输血科确认加急承接，"
                        "或等在途袋次闭环后再报——系统不静默排队"
                    ),
                    bag_no=bag_no,
                    request_no=request_no,
                    requesting_dept=dept,
                    priority=priority,
                    emergency=False,
                    in_flight=in_flight,
                    emergency_in_flight=self.emergency_in_flight(),
                    capacity=self._policy.capacity,
                    limit=limit,
                    basis=CAPACITY_BASIS.format(
                        limit=limit, version=self._policy.version
                    ),
                    policy_version=self._policy.version,
                )

        with self._lock:
            entry = _QueueEntry(bag_no=bag_no, emergency=emergency, admitted_at=moment)
            if emergency:
                # 急救插队：排在所有常规申请前面
                self._queue.insert(0, entry)
                self._emergency_in_flight += 1
            else:
                self._queue.append(entry)
            position = self._queue.index(entry) + 1

        deadline = self.deadline_minutes_for(emergency=emergency)
        return AdmissionDecision(
            admitted=True,
            code="",
            reason=(
                f"已受理，排在第 {position} 位"
                + ("（急救优先）" if emergency else "")
            ),
            bag_no=bag_no,
            request_no=request_no,
            requesting_dept=dept,
            priority=priority,
            emergency=emergency,
            in_flight=in_flight,
            emergency_in_flight=self.emergency_in_flight(),
            capacity=self._policy.capacity,
            limit=limit,
            queue_position=position,
            deadline_minutes=deadline,
            exemption_basis=EMERGENCY_EXEMPTION_BASIS if emergency else "",
            basis=(
                f"在途 {in_flight} 条未达上限 {limit} 条"
                f"（口径版本 {self._policy.version}）"
            ),
            policy_version=self._policy.version,
        )

    def release(self, bag_no: str) -> bool:
        """袋次闭环或作废后出队（在途数减一）。"""
        with self._lock:
            for index, entry in enumerate(self._queue):
                if entry.bag_no == bag_no:
                    self._queue.pop(index)
                    if entry.emergency:
                        self._emergency_in_flight = max(
                            0, self._emergency_in_flight - 1
                        )
                    return True
        return False

    # -- 时限 -------------------------------------------------------------

    def deadline_minutes_for(self, *, emergency: bool, seq: int = 1) -> int:
        """这一环的时限：急救取缩短值，常规取常规值。

        时限一律从**版本化环节配置**取（各环都有 ``deadline_minutes`` 与
        ``emergency_deadline_minutes``），本模块不另编一套数字。配置不在时
        返回 0，表示这一环的时限未定。
        """
        if self._config is None:
            return 0
        try:
            spec = self._config.by_seq(seq)
        except Exception:  # pragma: no cover - 配置异常由装载期挡住
            return 0
        return spec.emergency_deadline_minutes if emergency else spec.deadline_minutes
