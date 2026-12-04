"""替身责任通道节点：迎检与评审前，用模拟袋次把全链跑一遍。

**源产品主路径**（对应 ``github_ref/vllm/rust/src/mock-engine/src/lib.rs``）：

源产品的替身节点是一个独立进程，按 ``--engine-count`` 起若干个引擎节点；每个
节点先与前端完成一次握手（``connect_to_frontend`` 里的 HELLO / READY），随后
分成两个循环：**IO 循环**把进来的请求收进输入队列，**引擎循环**从输入队列取
请求、算出结果、推进输出队列。整条主路径是「接请求 → 算结果 → 推结果」。

本模块按同一条主路径自实现，把「引擎」换成「责任岗位」：

=============================  ==========================  ==========================
源产品                        本产品                      验收
=============================  ==========================  ==========================
``--engine-count``            替身责任通道条数            注册表里出现 N 个替身通道
``--output-token-chunk-size`` 一条回传里的观察项条数        观察回传最多 N 项
``--seed``                    确定性种子                  同种子两次产出逐条一致
HELLO / READY 握手            向注册表登记并置为可派        握手结论可查
IO 循环                       接棒（:meth:`MockNode.accept`）   任务进输入队列
引擎循环                       产出回传（:meth:`MockNode.produce`） 回传逐条落在链上
=============================  ==========================  ==========================

**演练不碰生产数据**：袋号一律以 ``DRILL-`` 开头；演练记录单独写进
``data/drill/``，与真实审核记录物理分开（见 :mod:`blood_audit.drill.runner`）。
"""

from __future__ import annotations

import random
import threading
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from ..routing.registry import (
    ChannelRole,
    RegistryError,
    ResponsibleChannel,
    ResponsibilityRegistry,
)

__all__ = [
    "DEFAULT_MOCK_NODES",
    "KIND_AUDIT_ARCHIVED",
    "KIND_BEDSIDE_OBSERVATION",
    "KIND_CLINICAL_APPROVAL",
    "KIND_CROSSMATCH_RESULT",
    "KIND_DISPENSE_RECORDED",
    "KIND_PROCEDURE_RECORDED",
    "HandshakeResult",
    "MockCallback",
    "MockNode",
    "MockNodeConfig",
    "MockTask",
    "OBSERVATION_VALUES",
]

#: 回传类型（对应「引擎」算出来的几种结果）
KIND_CLINICAL_APPROVAL = "clinical.approval"
KIND_BEDSIDE_OBSERVATION = "bedside.observation"
KIND_CROSSMATCH_RESULT = "crossmatch.result"
KIND_DISPENSE_RECORDED = "dispense.recorded"
KIND_PROCEDURE_RECORDED = "procedure.recorded"
KIND_AUDIT_ARCHIVED = "audit.archived"

#: 观察项的取值池。演练只用良性取值——演练记录会被翻出来看，别在演练里造出
#: 一条看着像真事故的记录。
OBSERVATION_VALUES: dict[str, tuple[str, ...]] = {
    "输注速度": ("约 60 滴/分",),
    "患者反应": ("无不适",),
    "血压": ("120/80 mmHg", "130/85 mmHg"),
    "脉搏": ("78 次/分", "82 次/分"),
    "体温": ("36.5 ℃", "36.8 ℃"),
}

#: 替身节点的默认岗位配置：``(岗位, 科室, 工号)``。
#:
#: 四类责任岗位各一条：配血岗在输血科、临床医师与床旁护理在申请科室、
#: 医务科在医务科——与责任通道注册表的登记口径一致。
DEFAULT_MOCK_NODES: tuple[tuple[str, str, str], ...] = (
    (ChannelRole.BLOOD_BANK, "输血科", "SX-DRILL-01"),
    (ChannelRole.CLINICIAN, "普外科", "LC-DRILL-01"),
    (ChannelRole.BEDSIDE, "普外科", "HL-DRILL-01"),
    (ChannelRole.MEDICAL_AFFAIRS, "医务科", "YW-DRILL-01"),
)


@dataclass(frozen=True)
class MockNodeConfig:
    """替身节点配置。

    三个键对应源产品替身节点的三个命令行开关：

    * ``engine_count`` —— 起几个替身通道（``--engine-count``）；
    * ``output_chunk_size`` —— 一条观察回传里带几项观察（``--output-token-chunk-size``）；
    * ``seed`` —— 确定性种子（``--seed``）；同种子两次演练产出逐条一致。
    """

    engine_count: int = len(DEFAULT_MOCK_NODES)
    output_chunk_size: int = 3
    seed: int = 0
    handshake_address: str = "registry://blood-audit"

    def to_dict(self) -> dict[str, Any]:
        return {
            "engine_count": self.engine_count,
            "output_chunk_size": self.output_chunk_size,
            "seed": self.seed,
            "handshake_address": self.handshake_address,
        }


@dataclass(frozen=True)
class HandshakeResult:
    """一次握手的结论（对应源产品的 HELLO / READY 两步）。

    ``ok`` 为假表示这个替身通道没能接进责任通道注册表——**演练宁可少一条
    通道，也不能拿一条身份对不上的通道去派活**。
    """

    ok: bool
    node_id: str
    channel_id: str
    role: str
    dept: str
    staff_id: str
    at: datetime
    address: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "node_id": self.node_id,
            "channel_id": self.channel_id,
            "role": self.role,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "at": self.at.isoformat(sep=" "),
            "address": self.address,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class MockTask:
    """一条待办：某个袋次走到某一环，该由哪个岗位接。"""

    bag_no: str
    seq: int
    stage: str
    role: str
    dept: str
    at: datetime
    observation_items: tuple[str, ...] = ()
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class MockCallback:
    """替身节点产出的一条回传。

    ``payload`` 里的键就是统一袋链的字段名（``consent_signed_at`` 等），
    跑链的环节按原样落进链上——**替身回传与真实回传走同一条落库路径**，
    不另开一条只给演练走的捷径。
    """

    kind: str
    bag_no: str
    seq: int
    stage: str
    role: str
    dept: str
    staff_id: str
    at: datetime
    payload: dict[str, Any] = field(default_factory=dict)
    source_anchor: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "bag_no": self.bag_no,
            "seq": self.seq,
            "stage": self.stage,
            "role": self.role,
            "dept": self.dept,
            "staff_id": self.staff_id,
            "at": self.at.isoformat(sep=" "),
            "payload": dict(self.payload),
            "source_anchor": self.source_anchor,
        }


class MockNode:
    """一个替身责任通道：握手 → 接棒 → 产出回传。

    线程安全：演练的多个线程会同时唤起同一个节点。
    """

    def __init__(
        self,
        *,
        node_id: str,
        role: str,
        dept: str,
        staff_id: str,
        config: MockNodeConfig | None = None,
        registry: ResponsibilityRegistry | None = None,
        channel_id: str = "",
    ) -> None:
        self.node_id = node_id
        self.role = role
        self.dept = dept
        self.staff_id = staff_id
        self.config = config or MockNodeConfig()
        self.registry = registry
        self.channel_id = channel_id or f"CH-DRILL-{node_id}"
        self._rng = random.Random(f"{self.config.seed}|{self.node_id}")
        self._input: deque[MockTask] = deque()
        self._output: list[MockCallback] = []
        self._lock = threading.RLock()
        self._ready = False

    # -- 握手（HELLO / READY） --------------------------------------------

    @property
    def ready(self) -> bool:
        return self._ready

    def handshake(self, at: datetime | None = None) -> HandshakeResult:
        """HELLO / READY：向责任通道注册表登记自己，确认可派后才算握手成功。

        登记的是**真实可派的通道**——演练派活走的是与生产同一张注册表，
        所以替身通道必须真的能被派到活，否则演练跑出来的链路与生产对不上。
        """
        moment = at or datetime.now()
        if self.registry is None:
            return HandshakeResult(
                ok=False,
                node_id=self.node_id,
                channel_id=self.channel_id,
                role=self.role,
                dept=self.dept,
                staff_id=self.staff_id,
                at=moment,
                address=self.config.handshake_address,
                reason="没有给替身节点挂责任通道注册表",
            )
        existing = self.registry.find(self.channel_id)
        if existing is None:
            try:
                self.registry.register(
                    ResponsibleChannel(
                        channel_id=self.channel_id,
                        role=self.role,
                        staff_id=self.staff_id,
                        dept=self.dept,
                        shift="演练班次",
                    )
                )
            except RegistryError as exc:
                return HandshakeResult(
                    ok=False,
                    node_id=self.node_id,
                    channel_id=self.channel_id,
                    role=self.role,
                    dept=self.dept,
                    staff_id=self.staff_id,
                    at=moment,
                    address=self.config.handshake_address,
                    reason=str(exc),
                )
        elif (
            existing.role != self.role
            or existing.dept != self.dept
            or existing.staff_id != self.staff_id
        ):
            return HandshakeResult(
                ok=False,
                node_id=self.node_id,
                channel_id=self.channel_id,
                role=self.role,
                dept=self.dept,
                staff_id=self.staff_id,
                at=moment,
                address=self.config.handshake_address,
                reason=(
                    f"通道身份 {self.channel_id} 已登记为别的责任方"
                    f"（{existing.label}），换身份再握手"
                ),
            )
        # READY：探活一次，确认这条通道此刻可派
        self.registry.probe(self.channel_id, True, moment)
        self._ready = True
        return HandshakeResult(
            ok=True,
            node_id=self.node_id,
            channel_id=self.channel_id,
            role=self.role,
            dept=self.dept,
            staff_id=self.staff_id,
            at=moment,
            address=self.config.handshake_address,
        )

    # -- IO 循环：接棒 ----------------------------------------------------

    def accept(self, task: MockTask) -> None:
        """接棒：把任务收进输入队列（对应源产品的 IO 循环）。"""
        with self._lock:
            self._input.append(task)

    # -- 引擎循环：产出回传 ------------------------------------------------

    def produce(self, task: MockTask | None = None) -> list[MockCallback]:
        """产出回传（对应源产品的引擎循环）。

        没给任务时从输入队列取一条；给了任务就直接算。产出按
        ``output_chunk_size`` 分批——观察项多的时候分几批发回去，与源产品
        分块推送输出一个道理。
        """
        with self._lock:
            if task is None:
                if not self._input:
                    return []
                task = self._input.popleft()
            callbacks = self._build(task)
            self._output.extend(callbacks)
            return callbacks

    def run_task(self, task: MockTask) -> list[MockCallback]:
        """接棒 + 产出一步：演练主循环调的就是它。

        走的是**队列**那条路——先收进输入队列，再从队列里取出来算，
        与源产品的 IO 循环 → 引擎循环一个形状。直接传任务给
        :meth:`produce` 会绕过队列，队列里就留着一条没人算的活。
        """
        self.accept(task)
        return self.produce()

    def output(self) -> list[MockCallback]:
        """这个节点产出的全部回传（按产生顺序）。"""
        with self._lock:
            return list(self._output)

    def pending(self) -> int:
        with self._lock:
            return len(self._input)

    # -- 回传内容 ---------------------------------------------------------

    def _build(self, task: MockTask) -> list[MockCallback]:
        kind = _callback_kind(task.stage, task.role)
        anchor = (
            f"演练记录 {task.bag_no} · {task.stage}"
        )
        if kind == KIND_BEDSIDE_OBSERVATION:
            return self._build_observations(task, anchor)
        payload = self._build_payload(kind, task)
        return [
            MockCallback(
                kind=kind,
                bag_no=task.bag_no,
                seq=task.seq,
                stage=task.stage,
                role=task.role,
                dept=task.dept,
                staff_id=self.staff_id,
                at=task.at,
                payload=payload,
                source_anchor=anchor,
            )
        ]

    def _build_payload(self, kind: str, task: MockTask) -> dict[str, Any]:
        moment = task.at
        if kind == KIND_CLINICAL_APPROVAL and task.stage == "输血治疗知情同意":
            return {
                "consent_signed_at": moment,
                "consent_signed_by": self.staff_id,
            }
        if kind == KIND_CLINICAL_APPROVAL and task.stage == "适应证判断":
            return {
                "indication_approved_by": self.staff_id,
                "indication_approved_at": moment,
            }
        if kind == KIND_CLINICAL_APPROVAL and task.stage in (
            "输血后管理",
            "输后管理",
        ):
            return {
                "post_management_at": moment,
                "post_management_by": self.staff_id,
            }
        if kind == KIND_CROSSMATCH_RESULT:
            return {"crossmatch_result": "相容"}
        if kind == KIND_DISPENSE_RECORDED:
            return {
                "event_no": f"DRILL-DISP-{task.bag_no}",
                "issued_at": moment,
                "issued_by": self.staff_id,
            }
        if kind == KIND_PROCEDURE_RECORDED:
            return {
                "procedure_started_at": moment,
                "procedure_ended_at": moment + timedelta(minutes=60),
                "procedure_performed_by": self.staff_id,
            }
        if kind == KIND_AUDIT_ARCHIVED:
            return {
                "audit_archived_at": moment,
                "audit_archived_by": self.staff_id,
            }
        return {}

    def _build_observations(
        self, task: MockTask, anchor: str
    ) -> list[MockCallback]:
        """观察回传：按 ``output_chunk_size`` 分批发。"""
        items = list(task.observation_items) or list(OBSERVATION_VALUES)[:3]
        size = max(1, int(self.config.output_chunk_size))
        chunks = [items[index : index + size] for index in range(0, len(items), size)]
        callbacks: list[MockCallback] = []
        for order, chunk in enumerate(chunks, start=1):
            observations = []
            for name in chunk:
                pool = OBSERVATION_VALUES.get(name, ("已记录",))
                observations.append(
                    {
                        "item": name,
                        "value": self._rng.choice(pool),
                        "observed_at": task.at,
                        "recorder": self.staff_id,
                        "source_row": order * 100 + len(observations) + 1,
                    }
                )
            callbacks.append(
                MockCallback(
                    kind=KIND_BEDSIDE_OBSERVATION,
                    bag_no=task.bag_no,
                    seq=task.seq,
                    stage=task.stage,
                    role=task.role,
                    dept=task.dept,
                    staff_id=self.staff_id,
                    at=task.at,
                    payload={"observations": observations},
                    source_anchor=f"{anchor} · 第 {order} 批",
                )
            )
        return callbacks


def _callback_kind(stage: str, role: str) -> str:
    """这一环该产出哪种回传。

    口径与 :data:`blood_audit.chain.stages` 的九环节一致：审批三环（知情同意、
    适应证判断、输后管理）归临床医师，配血与发血归配血岗，输血执行与输中观察
    归床旁护理，最后的临床用血审核归医务科。

    环节名**两套都认**：环节配置（``stages.yaml``）写的是「输血中观察」「输血
    后管理」，路由表（``route_table.yaml``）写的是「输中观察」「输后管理」——
    两边指的是同一环，认错名字就会把床旁观察回传错记成别的回传。
    """
    if stage in ("输血治疗知情同意", "适应证判断", "输血后管理", "输后管理"):
        return KIND_CLINICAL_APPROVAL
    if stage == "配血":
        return KIND_CROSSMATCH_RESULT
    if stage == "取血发血":
        return KIND_DISPENSE_RECORDED
    if stage == "临床输血":
        return KIND_PROCEDURE_RECORDED
    if stage in ("输血中观察", "输中观察"):
        return KIND_BEDSIDE_OBSERVATION
    if stage == "临床用血审核":
        return KIND_AUDIT_ARCHIVED
    return KIND_CLINICAL_APPROVAL if role == ChannelRole.CLINICIAN else KIND_AUDIT_ARCHIVED
