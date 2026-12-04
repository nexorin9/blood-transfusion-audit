"""演练模式入口：注入一批模拟袋次，把九环节全链跑通一遍。

**迎检与评审前要能演练全链而不碰生产数据**——这是输血科最实在的一个需求：
评审组要看「九环节到底怎么走、卡了会报到谁」，这时候既不能拿真实的在途袋次
来演（那是别的病人的血），也不能光靠嘴讲。

演练走的是**与生产同一条主路径**：

    模拟袋次 → 准入闸门 → 起链 → 逐环派给替身责任通道 → 替身回传落链
             → 九环节走完 → 演练记录单独落盘

真实回传与替身回传落在链上的路径是同一条（都走 ``chain.fields``），
所以演练跑通不代表真实回传也能跑通——但反过来也成立：演练跑不通，
真实回传一定也跑不通。

**演练记录与真实审核记录物理分开**：

* 袋号一律以 ``DRILL-`` 开头；
* 记录写进 ``data/drill/drill-records.jsonl``，不进 ``chain_state`` 表；
* 每条记录都带 ``drill: true`` 标记。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from ..chain.deadline import deadline_seconds
from ..chain.machine import ChainMachine, StageConfig, load_stage_config
from ..models import BagChain, Observation, ResponsibleParty, make_patient_ref
from ..routing.dispatch import Dispatcher, load_route_table
from ..routing.registry import ChannelRole, ResponsibilityRegistry
from .admission import (
    AdmissionDecision,
    AdmissionGate,
    AdmissionPolicy,
    AdmissionRequest,
)
from .mock_node import (
    DEFAULT_MOCK_NODES,
    KIND_DISPENSE_RECORDED,
    HandshakeResult,
    MockCallback,
    MockNode,
    MockNodeConfig,
    MockTask,
)
from ..drill_scope import (
    DRILL_BAG_PREFIX,
    DRILL_SOURCE_KIND,
    is_drill_record,
)

__all__ = [
    "DRILL_BAG_PREFIX",
    "DRILL_SOURCE_KIND",
    "DrillOptions",
    "DrillReport",
    "DrillRequest",
    "DrillRunner",
    "DrillScopeError",
    "run_drill",
]


class DrillScopeError(RuntimeError):
    """演练作用域出错——最常见的是「没带演练标记的链被塞进演练路径」。"""


@dataclass(frozen=True)
class _DrillOwner:
    """这一环的接手人：既是产出回传的替身节点，也是派发时认领的责任方。"""

    channel_id: str
    staff_id: str
    dept: str
    role: str
    shift: str
    node: MockNode

#: 演练袋号前缀。带这个前缀的袋次**永远不是**真实袋次。
#: 真源在 :mod:`blood_audit.drill.scope`（导出与统计层也用那一份口径），
#: 这里直接沿用，导出层与落库层判定的是同一份前缀。

#: 各环节相对起点的偏移（分钟）。顺序按九环节排，时间单调递增——
#: 环节时序反转是判定内核要抓的问题，演练数据自己不能先犯。
STAGE_OFFSETS: dict[int, int] = {
    1: 0,
    2: 10,
    3: 20,
    4: 25,
    5: 30,
    6: 40,
    7: 50,
    8: 120,
    9: 130,
}


@dataclass(frozen=True)
class DrillRequest(AdmissionRequest):
    """一条演练用血申请（喂给准入闸门的入参）。

    字段口径与真实受理一致（继承 :class:`AdmissionRequest`），因此闸门在
    演练与生产上跑的是同一段代码。``base_at`` 是这条袋次的时间起点——各环节
    的时间都从它往后推，保证同一袋次内时间单调递增（时序反转是判定内核要抓
    的问题，演练数据自己不能先犯）。
    """

    base_at: datetime = datetime(2026, 1, 5, 8, 0)


@dataclass(frozen=True)
class DrillOptions:
    """演练参数。"""

    bags: int = 3
    seed: int = 20260101
    capacity: int = 200
    emergency_capacity: int = 60
    dept: str = "普外科"
    #: 每隔几条插一条急救用血（0 = 不插）
    emergency_every: int = 0
    out_dir: Path = Path("data/drill")
    base_at: datetime = datetime(2026, 1, 5, 8, 0)
    #: 急救袋次是否豁免前置审批（R3）
    exempt_emergency_approval: bool = True
    node_config: MockNodeConfig = field(default_factory=MockNodeConfig)
    #: 写库地址（空 = 只落 JSONL，不碰落库层）
    store_url: str = ""
    #: 演练记录是否写进落库层。写进去也只是**带演练标记**的记录——
    #: 导出与统计默认按标记排除，需要时由参数显式纳入。
    write_to_store: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "bags": self.bags,
            "seed": self.seed,
            "capacity": self.capacity,
            "emergency_capacity": self.emergency_capacity,
            "dept": self.dept,
            "emergency_every": self.emergency_every,
            "out_dir": str(self.out_dir),
            "base_at": self.base_at.isoformat(sep=" "),
            "exempt_emergency_approval": self.exempt_emergency_approval,
            "node_config": self.node_config.to_dict(),
            "store_url": self.store_url,
            "write_to_store": self.write_to_store,
        }


@dataclass
class DrillReport:
    """一次演练的结论。"""

    run_id: str
    injected: int
    admitted: int
    rejected: int
    closed: int
    callbacks: int
    records_path: str = ""
    summary_path: str = ""
    decisions: list[AdmissionDecision] = field(default_factory=list)
    handshakes: list[HandshakeResult] = field(default_factory=list)
    chains: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "injected": self.injected,
            "admitted": self.admitted,
            "rejected": self.rejected,
            "closed": self.closed,
            "callbacks": self.callbacks,
            "records_path": self.records_path,
            "summary_path": self.summary_path,
            "decisions": [item.to_dict() for item in self.decisions],
            "handshakes": [item.to_dict() for item in self.handshakes],
            "chains": list(self.chains),
        }

    def summary_text(self) -> str:
        return (
            f"演练完成：注入 {self.injected} 条 · 受理 {self.admitted} 条 · "
            f"拒收 {self.rejected} 条 · 闭环 {self.closed} 条 · "
            f"回传 {self.callbacks} 条"
        )


class DrillRunner:
    """演练主循环。

    三步走：**受理**（批量过准入闸门）→ **跑链**（逐环派给替身通道）→
    **落盘**（演练记录单独存）。
    """

    def __init__(
        self,
        options: DrillOptions | None = None,
        *,
        machine: ChainMachine | None = None,
        config: StageConfig | None = None,
        registry: ResponsibilityRegistry | None = None,
    ) -> None:
        self.options = options or DrillOptions()
        self.config = config or load_stage_config()
        self.registry = registry or ResponsibilityRegistry()
        self._machine = machine or ChainMachine(
            self.config,
            resolver=self._resolver,
            exempt_emergency_confirmation=self.options.exempt_emergency_approval,
        )
        #: 演练走的是**生产同一条派发链路**：责任通道注册表 → 派发器 →
        #: claim 锁 → 租约。演练不自己造一条捷径——演练跑得通，说明生产那
        #: 一条也跑得通。
        self._dispatcher = Dispatcher(
            self.registry,
            load_route_table(),
            deadline_resolver=lambda chain, seq: deadline_seconds(
                chain, self._machine.spec(seq)
            ),
        )
        self._nodes: list[MockNode] = []
        self._in_flight = 0
        self._store = None
        self._audit_store = None
        self.run_id = f"drill-{self.options.seed}-{self.options.bags}"

    # -- 替身通道 ---------------------------------------------------------

    @property
    def machine(self) -> ChainMachine:
        return self._machine

    @property
    def nodes(self) -> list[MockNode]:
        return list(self._nodes)

    def start_nodes(self, at: datetime | None = None) -> list[HandshakeResult]:
        """起替身责任通道并完成握手（HELLO / READY）。"""
        moment = at or self.options.base_at
        results: list[HandshakeResult] = []
        # 演练的种子要真的落到替身节点的取数上——否则「同种子可复现」只是
        # 一句空话：换个种子，产出却一模一样。
        node_config = self.options.node_config
        if not node_config.seed:
            node_config = replace(node_config, seed=self.options.seed)
        for index, (role, dept, staff_id) in enumerate(DEFAULT_MOCK_NODES, start=1):
            node = MockNode(
                node_id=f"{index:02d}",
                role=role,
                dept=dept,
                staff_id=staff_id,
                config=node_config,
                registry=self.registry,
            )
            result = node.handshake(moment)
            results.append(result)
            if result.ok:
                self._nodes.append(node)
        return results

    def _node_for(self, role: str, dept: str) -> MockNode | None:
        for node in self._nodes:
            if node.role == role and node.dept == dept:
                return node
        return None

    def _node_by_channel(self, channel_id: str) -> MockNode | None:
        """按通道号找回替身节点（派发结论指到的是通道，产出回传的是节点）。"""
        for node in self._nodes:
            if node.channel_id == channel_id:
                return node
        return None

    def _owner_for(self, seq: int, chain: BagChain) -> "_DrillOwner | None":
        """这一环该由谁接手。

        口径与派发器**完全一致**：按路由表取这一环的岗位与科室，再从注册表
        里挑当前可派的通道（排序也一样）。所以演练里「产出回传的人」与
        「派发时认领的人」是同一个，不会出现各干各的。
        """
        rule = self._dispatcher.resolve_rule(seq)
        dept = rule.resolve_dept(chain)
        if not dept:
            return None
        for channel in self.registry.candidates(rule.role, dept):
            if not channel.is_available:
                continue
            node = self._node_by_channel(channel.channel_id)
            if node is None:
                continue
            return _DrillOwner(
                channel_id=channel.channel_id,
                staff_id=channel.staff_id,
                dept=channel.dept,
                role=channel.role,
                shift=channel.shift,
                node=node,
            )
        return None

    def _resolver(self, chain: BagChain, spec: Any) -> ResponsibleParty | None:
        """责任方解析钩子：**按路由表与注册表解析这一环的责任岗位**。

        演练派活走的是生产那条链路——注册表 → 派发器 → claim 锁 → 租约。
        所以这一环的责任方不是「找个替身节点填上」，而是按**同一张路由表**与
        **同一张注册表**解析出来的人。派发时认领到谁，责任方就是谁。

        解析不出来时返回 ``None``——由状态机只归属到科室（人未定），
        **不猜人**。
        """
        owner = self._owner_for(spec.seq, chain)
        if owner is None:
            return None
        return ResponsibleParty(
            staff_id=owner.staff_id, dept=owner.dept, shift=owner.shift
        )

    # -- 准入 -------------------------------------------------------------

    def _gate(self) -> AdmissionGate:
        return AdmissionGate(
            AdmissionPolicy(
                capacity=self.options.capacity,
                emergency_capacity=self.options.emergency_capacity,
            ),
            in_flight_provider=lambda: self._in_flight,
            config=self.config,
        )

    # -- 模拟袋次 ---------------------------------------------------------

    def _requests(self) -> list[DrillRequest]:
        requests: list[DrillRequest] = []
        every = max(0, int(self.options.emergency_every))
        for index in range(1, self.options.bags + 1):
            emergency = bool(every) and (index % every == 0)
            requests.append(
                DrillRequest(
                    bag_no=f"{DRILL_BAG_PREFIX}2026-{index:04d}",
                    request_no=f"{DRILL_BAG_PREFIX}REQ-{index:04d}",
                    requesting_dept=self.options.dept,
                    priority="急救" if emergency else "常规",
                    emergency=emergency,
                    base_at=self.options.base_at + timedelta(days=index - 1),
                )
            )
        return requests

    def _chain_for(self, request: DrillRequest) -> BagChain:
        base = request.base_at
        chain = BagChain(bag_no=request.bag_no)
        chain.source_kind = DRILL_SOURCE_KIND
        chain.fields.update(
            {
                "request_no": request.request_no,
                "requesting_dept": request.requesting_dept,
                "priority": request.priority,
                "emergency": request.emergency,
                "abo": "A",
                "rhd": "Positive",
                "volume_ml": 2,
                "product_code": "DRILL-PRODUCT-01",
                "request_at": base,
                "config_version": self.config.version,
            }
        )
        chain.patient_ref = make_patient_ref(request.bag_no)
        return chain

    # -- 主循环 -----------------------------------------------------------

    def run(self) -> DrillReport:
        """跑一次演练。"""
        report = DrillReport(
            run_id=self.run_id,
            injected=self.options.bags,
            admitted=0,
            rejected=0,
            closed=0,
            callbacks=0,
        )
        report.handshakes = self.start_nodes(self.options.base_at)

        gate = self._gate()
        requests = self._requests()

        # —— 第零步：接落库层（可选）——
        # 接上之后演练记录会带着演练标记落库，导出与统计默认把们挡在外面。
        self._open_stores()

        # —— 第一步：批量受理（过准入闸门）——
        admitted: list[tuple[DrillRequest, AdmissionDecision]] = []
        records: list[dict[str, Any]] = []
        for index, request in enumerate(requests, start=1):
            decision = gate.check_admission(request, at=self.options.base_at)
            report.decisions.append(decision)
            if not decision.admitted:
                report.rejected += 1
                # 被拒的袋次**也要留记录**——拒收这件事本身就是演练要演的东西，
                # 不能只留在内存里，事后没人知道这条袋次被拒过。
                rejected_record = {
                    "drill": True,
                    "record_kind": "drill",
                    "source_kind": DRILL_SOURCE_KIND,
                    "run_id": self.run_id,
                    "bag_no": request.bag_no,
                    "request_no": request.request_no,
                    "requesting_dept": request.requesting_dept,
                    "priority": request.priority,
                    "emergency": request.emergency,
                    "admitted": False,
                    "code": decision.code,
                    "reason": decision.reason,
                    "in_flight": decision.in_flight,
                    "limit": decision.limit,
                    "state": "",
                    "closed": False,
                    "stages": [],
                    "events": [],
                    "observations": [],
                    "callbacks": [],
                    "stopped_reason": decision.reason,
                    "config_version": self.config.version,
                    "route_version": "route-2026.12.03-1",
                }
                records.append(rejected_record)
                report.chains.append(
                    {
                        "drill": True,
                        "bag_no": request.bag_no,
                        "admitted": False,
                        "code": decision.code,
                        "reason": decision.reason,
                        "in_flight": decision.in_flight,
                        "limit": decision.limit,
                    }
                )
                continue
            self._in_flight += 1
            report.admitted += 1
            admitted.append((request, decision))

        # —— 第二步：逐袋跑链 ——
        for request, decision in admitted:
            chain = self._chain_for(request)
            record, callbacks = self._run_chain(chain, decision)
            report.callbacks += callbacks
            if record.get("closed"):
                report.closed += 1
            records.append(record)
            report.chains.append(
                {
                    "drill": True,
                    "bag_no": chain.bag_no,
                    "admitted": True,
                    "state": record.get("state"),
                    "closed": record.get("closed"),
                    "stages": len(record.get("stages", [])),
                    "callbacks": callbacks,
                    "emergency": request.emergency,
                    "queue_position": decision.queue_position,
                }
            )

        # —— 第三步：演练记录单独落盘 ——
        out_dir = Path(self.options.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        records_path = out_dir / "drill-records.jsonl"
        with records_path.open("w", encoding="utf-8") as handle:
            for record in records:
                handle.write(
                    json.dumps(record, ensure_ascii=False, default=str) + "\n"
                )
        summary_path = out_dir / "drill-summary.json"
        summary_path.write_text(
            json.dumps(report.to_dict(), ensure_ascii=False, indent=2, default=str)
            + "\n",
            encoding="utf-8",
        )
        report.records_path = str(records_path)
        report.summary_path = str(summary_path)
        self._close_stores()
        return report

    def _open_stores(self) -> None:
        """接上落库层（可选）。

        演练默认**不碰库**——只落 ``data/drill/`` 下的 JSONL。要在真库上跑
        演练（比如迎检当天就在这台服务器上走一遍），显式开 ``write_to_store``
        并给 ``store_url``；写进去的记录带演练标记，导出与统计默认排除。
        """
        if not self.options.write_to_store or not self.options.store_url:
            return
        from ..audit.chain_store import AuditChainStore
        from ..stream.store import StreamStore

        self._store = StreamStore(self.options.store_url)
        self._audit_store = AuditChainStore(engine=self._store.engine)

    def _close_stores(self) -> None:
        for store in (self._store, self._audit_store):
            if store is None:
                continue
            try:
                store.close()
            except Exception:  # pragma: no cover - 关闭失败不该影响演练结论
                pass
        self._store = None
        self._audit_store = None

    def _run_chain(
        self, chain: BagChain, decision: AdmissionDecision
    ) -> tuple[dict[str, Any], int]:
        """把一条模拟袋次从起链跑到闭环。

        每一环都走**生产同一条派发链路**，顺序也一样：

            责任岗位产出回传 → 回传落链（确认点因此满足）→ 推进到这一环
            → 派发这一环（认领 + 签租约 + 责任方盖到链上节点）

        派发用的是注册表里登记在册、此刻可派的替身通道——派到了谁，这一环的
        责任方就是谁，不是代码里写死的替身节点。演练跑得通，说明生产那条
        链路也跑得通；反过来不成立，所以演练不能自己造捷径。
        """
        base = chain.request.requested_at or self.options.base_at
        callbacks: list[MockCallback] = []
        dispatches: list[dict[str, Any]] = []
        stopped_reason = ""

        # —— 起链：第 1 环（用血申请）——
        started = self._machine.start(
            chain,
            at=base,
            source_anchor=f"演练记录 {chain.bag_no} · 用血申请",
            subject="演练",
        )
        # —— 派发第 1 环：认领 + 把责任方盖到刚建好的节点上 ——
        first = self._dispatcher.dispatch(chain, 1, at=base)
        dispatches.append(self._dispatch_entry(first))
        if not first.dispatched:
            stopped_reason = first.reason
        else:
            for seq in range(2, self.config.last.seq + 1):
                spec = self._machine.spec(seq)
                at = base + timedelta(minutes=STAGE_OFFSETS.get(seq, seq * 10))
                owner = self._owner_for(seq, chain)
                if owner is None:
                    stopped_reason = f"没有可派的通道接手「{spec.stage}」"
                    break
                task = MockTask(
                    bag_no=chain.bag_no,
                    seq=seq,
                    stage=spec.stage,
                    role=owner.role,
                    dept=owner.dept,
                    at=at,
                    observation_items=spec.required_observation_items,
                )
                # 急救场景：前置审批**不产出**——血已经在输了，签字随后补。
                # 链能不能往下走，取决于豁免开关开没开：开了（R3）就往下走，
                # 没开就停在待确认等人签字。演练要能演这两条路。
                if chain.request.is_emergency and spec.confirmation_point:
                    produced: list[MockCallback] = []
                else:
                    produced = owner.node.run_task(task)
                callbacks.extend(produced)
                for callback in produced:
                    self._apply(chain, callback)
                advanced = self._machine.advance(
                    chain,
                    seq,
                    at=at,
                    source_anchor=f"演练记录 {chain.bag_no} · {spec.stage}",
                    subject=owner.staff_id,
                )
                if not advanced.ok:
                    stopped_reason = advanced.reason
                    break
                # 派发这一环：认领 + 签租约 + 责任方盖到链上节点（与生产同序）
                outcome = self._dispatcher.dispatch(chain, seq, at=at)
                dispatches.append(self._dispatch_entry(outcome))
                if not outcome.dispatched:
                    stopped_reason = outcome.reason
                    break
            self._persist(chain, at=base)

        state = chain.state
        record = {
            "drill": True,
            "record_kind": "drill",
            "source_kind": DRILL_SOURCE_KIND,
            "run_id": self.run_id,
            "bag_no": chain.bag_no,
            "request_no": chain.request.request_no,
            "requesting_dept": chain.request.requesting_dept,
            "priority": chain.request.priority,
            "emergency": chain.request.emergency,
            "patient_ref": chain.patient_ref or "",
            "admitted": True,
            "queue_position": decision.queue_position,
            "admission_reason": decision.reason,
            "state": state.value,
            "closed": state.value == "已闭环",
            "stages": [node.to_dict() for node in chain.stages],
            "events": [event.to_dict() for event in chain.events],
            "observations": [item.to_dict() for item in chain.observations],
            "callbacks": [item.to_dict() for item in callbacks],
            "dispatches": dispatches,
            "stopped_reason": stopped_reason,
            "config_version": self.config.version,
            "route_version": "route-2026.12.03-1",
        }
        return record, len(callbacks)

    def _dispatch_entry(self, outcome: Any) -> dict[str, Any]:
        """一次派发结论的可复核留痕：派给谁、按哪一版路由表、租约多长。"""
        decision = getattr(outcome, "decision", None)
        claim = self._dispatcher.holder(getattr(outcome, "bag_no", ""))
        return {
            "seq": getattr(outcome, "seq", 0),
            "stage": getattr(outcome, "stage", ""),
            "status": getattr(outcome, "status", ""),
            "reason": getattr(outcome, "reason", ""),
            "config_version": getattr(outcome, "config_version", ""),
            "channel_id": decision.channel_id if decision else "",
            "staff_id": decision.staff_id if decision else "",
            "dept": decision.dept if decision else "",
            "source_anchor": decision.source_anchor if decision else "",
            "lease_seconds": (
                claim.lease.lease_seconds if claim and claim.lease else 0
            ),
        }

    def _persist(self, chain: BagChain, *, at: datetime) -> None:
        """演练记录写进落库层（可选）。

        写进去的是**带演练标记**的记录：``chain_state.source_kind='drill'``，
        审计链上的袋号带 ``DRILL-`` 前缀。导出与统计按 :mod:`.scope` 的口径
        默认把它们挡在外面，需要时由参数显式纳入。

        写库不是必须的——不接落库层时演练只落 ``data/drill/`` 下的 JSONL，
        连生产库都不碰。
        """
        if self._store is None:
            return
        if not is_drill_record(
            {"bag_no": chain.bag_no, "source_kind": chain.source_kind}
        ):
            # 演练路径里混进了不带演练标记的链——这是 bug，不是配置问题。
            # 宁可写不进去，也不能让一条来路不明的记录混进审核底稿。
            raise DrillScopeError(
                f"袋次 {chain.bag_no} 没有演练标记，拒绝写进落库层"
            )
        self._store.apply_chain(chain, [], at=at)
        if self._audit_store is not None:
            self._audit_store.apply_transition(
                chain, [], chain_events=list(chain.events), at=at
            )

    def _apply(self, chain: BagChain, callback: MockCallback) -> None:
        """把一条替身回传落到链上——**与真实回传同一条路径**。"""
        payload = dict(callback.payload)
        observations = payload.pop("observations", None)
        if callback.kind == KIND_DISPENSE_RECORDED:
            # 发血走专门登记口：幂等键与「一袋两发」的唯一键在那里
            self._machine.record_dispense(
                chain,
                event_no=str(payload.get("event_no") or ""),
                issued_at=payload.get("issued_at"),
                issued_by=str(payload.get("issued_by") or ""),
                at=callback.at,
                source_anchor=callback.source_anchor,
                subject=callback.staff_id,
            )
            return
        for key, value in payload.items():
            chain.fields[key] = value
            chain.fields_raw.setdefault(key, str(value))
        if observations:
            for item in observations:
                chain.observations.append(
                    Observation(
                        item=str(item.get("item") or ""),
                        value=str(item.get("value") or ""),
                        observed_at=item.get("observed_at"),
                        recorder=str(item.get("recorder") or ""),
                        source_row=int(item.get("source_row") or 0),
                    )
                )


def run_drill(options: DrillOptions | None = None) -> DrillReport:
    """跑一次演练（便捷入口）。"""
    return DrillRunner(options).run()
