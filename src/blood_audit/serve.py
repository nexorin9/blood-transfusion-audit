"""常驻受理台：进程入口、HTTP 路由与实时通道。

    python -m blood_audit.serve --host 127.0.0.1 --port 8080

浏览器打开 ``http://127.0.0.1:8080/console/`` 就是输血科的受理台；CLI 只作
运维通道（回放、自检、对拍）。

**启动即自检**：缺凭据就报错退出，并逐项点名该从哪个系统取——受理台带着
半套凭据起来，比压根不起更麻烦。

路由分工与源产品的常驻受理入口同构：先注册业务路由，再挂异常处理与中间件，
最后返回可交给 ASGI 服务器的应用对象。区别只在于**推**：那边推生成结果，
这边推环节推进、漏环告警与回写结果。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from .audit.chain_store import AuditChainStore, records_from_events
from .chain import (
    DEFAULT_STAGES_PATH,
    ChainMachine,
    load_stage_config,
    load_stage_registry,
)
from .chain.adjudication import ADJUDICATION_CODES, AdjudicationError
from .chain.deadline import deadline_seconds, duty_resolver, judge_missed
from .config import ConfigError, Settings, enforce_ready, load_settings
from .console_query import (
    DEFAULT_PAGE_SIZE,
    TERMINAL_STATUSES,
    QueryError,
    filter_items,
    paginate,
    sort_items,
)
from .drill.admission import (
    AdmissionGate,
    AdmissionPolicy,
    AdmissionRejectionLedger,
    AdmissionRequest,
)
from .errors import IngestError, ServiceError
from .ingest.health import ChannelHealth
from .ingest.redact import current_redactor, scrub_exception
from .logging_setup import configure_logging, get_logger
from .metrics import MetricsCollector
from .models import DEFAULT_REF_SALT, BagChain, make_patient_ref
from .outbound import Deliverer, HttpOutboundTransport
from .routing import Dispatcher, default_registry, load_route_table
from .routing.duty import load_duty_table
from .routing.fallback import FallbackRouter, load_fallback_config
from .routing.lease import LEASE_ERROR_CODES, LeaseError, LeasePolicy
from .sentinel.escalation import (
    ESCALATION_ERROR_CODES,
    EscalationChain,
    EscalationError,
    load_escalation_config,
)
from .sentinel.notify import (
    NOTIFY_ERROR_CODES,
    Notifier,
)
from .sentinel.probe import (
    BEDSIDE_RETURN_CHANNEL,
    PROBE_KIND_BEDSIDE,
    PROBE_KIND_NOTIFY,
    PROBE_KIND_RESPONSIBILITY,
    PROBE_KINDS,
    LivenessProbe,
)
from .stream import (
    KIND_ESCALATION,
    KIND_MISSED_RING,
    KIND_NOTIFY_SENT,
    KIND_REQUEST_ACCEPTED,
    SourceAnchor,
    StreamEvent,
    StreamEventBus,
    StreamStore,
    admission_rejected_event,
    hash_payload,
    render_sse_frame,
    request_accepted_event,
    stage_advanced_event,
)
from .wiring import ChainWiring
from .writeback.queue import PENDING_ERROR_CODES, PendingWritebackQueue, RetryPolicy

__all__ = [
    "AdjudicationIn",
    "BloodRequestIn",
    "EscalationRespondIn",
    "SentinelProbeIn",
    "build_app",
    "init_entrypoints_middleware",
    "init_exception_handler",
    "main",
    "register_api_routers",
]

WEB_DIR = Path(__file__).parent / "web"
#: SSE 轮询间隔（秒）：事件总线按序把新事件推过来，这一格只决定**兜底**
#: 多久捞一次库（巡检写的事件走这条路）。实时事件本身是推过来的。
SSE_POLL_INTERVAL = 0.05
#: SSE 心跳间隔（秒）：中间没有事件时发一行注释帧，防止代理掐断长连接。
SSE_KEEPALIVE_INTERVAL = 15.0
#: 认领租约巡检间隔（秒）：常驻服务每隔多久扫一遍在途袋次，把**租约已到期**
#: 的认领收回来。责任人断线不续租，棒不会永远挂在他手上。
LEASE_SWEEP_INTERVAL = 30.0
#: 漏环巡检间隔（秒）：常驻服务每隔多久扫一遍在途袋次，把**超了时**的环节
#: 判成漏环。比租约巡检稀——漏环是给人看的告警，按分钟刷屏没人看。
MISSED_SWEEP_INTERVAL = 60.0
#: 升级巡检间隔（秒）：常驻服务每隔多久扫一遍升级单，把**超时未响应**的
#: 升到下一级。升级单的时间单位是分钟，巡检太稀就升得慢。
ESCALATION_SWEEP_INTERVAL = 30.0
#: 写回待办巡检间隔（秒）：常驻服务每隔多久扫一遍写回待办队列，把**到点该
#: 重发**的那几条发出去。退避基准是 30 秒，巡检要比它细。
WRITEBACK_SWEEP_INTERVAL = 60.0


def tokens_css_path() -> Path | None:
    """设计令牌文件的位置。

    受理台挂在 ``/console/`` 下，样式表里的相对路径会被这个前缀带偏，令牌
    因此走站点绝对路径 ``/tokens.css``——由本函数找到文件后由路由送出。
    找不到时**不静默返回空样式**：页面会退化成浏览器默认样式，所以宁可报
    404 并在注释里说清楚该配哪个环境变量。
    """
    candidates: list[Path] = []
    override = os.environ.get("BLOOD_TOKENS_PATH", "").strip()
    if override:
        candidates.append(Path(override).expanduser())
    here = Path(__file__).resolve()
    # src/blood_audit/serve.py → parents[2] 是项目根（tokens.css 的真源位置）
    candidates.append(here.parents[2] / "tokens.css")
    for path in candidates:
        if path.is_file():
            return path
    return None


class BloodRequestIn(BaseModel):
    """一条用血申请的受理入参。"""

    bag_no: str = Field(min_length=1, description="袋号（主键）")
    request_no: str = Field(default="", description="用血申请单号")
    requesting_dept: str = Field(default="", description="申请科室")
    priority: str = Field(default="常规", description="优先级")
    emergency: bool = Field(default=False, description="急救标志")
    abo: str = Field(default="", description="血型 ABO")
    rhd: str = Field(default="", description="血型 RhD")
    volume_ml: int | None = Field(default=None, description="容量（ml）")
    product_code: str = Field(default="", description="产品编码")
    crossmatch_result: str = Field(default="", description="配血结果")
    issued_at: str | None = Field(default=None, description="发血时间（ISO8601）")
    patient_ref: str = Field(default="", description="已脱敏的患者标识（可选）")
    admission_no: str = Field(
        default="", description="住院号（只在受理瞬间算哈希，不落库）"
    )
    subject: str = Field(default="", description="受理人工号")
    subject_dept: str = Field(default="", description="受理人科室")


class SentinelProbeIn(BaseModel):
    """一次探针回报的入参。

    **「通」与「不通」都要报**：报「通了」→ 解除哨兵，受影响的袋次重新纳入
    派发队列（恢复自愈）；报「不通」→ 连续失败达阈值即置哨兵，标红并按兜底
    顺序切备用。只报不通不报通，通道修好了也得等人想起来点一下。
    """

    channel_id: str = Field(min_length=1, description="通道身份")
    ok: bool = Field(description="这次探针通没通")
    reason: str = Field(default="", description="失败原因或备注")
    kind: str = Field(
        default=PROBE_KIND_RESPONSIBILITY,
        description=f"探针种类：{' / '.join(PROBE_KINDS)}",
    )


class ClaimActionIn(BaseModel):
    """认领租约动作的入参（续租 / 释放）。

    **只有工号，没有姓名**——认领、续租、释放都记主体工号就够了，工号能对回
    值班表，姓名不进事件链。
    """

    staff_id: str = Field(min_length=1, description="责任人工号")
    reason: str = Field(default="", description="释放原因（释放时填）")


class AdjudicationIn(BaseModel):
    """人工裁定的入参。

    **裁定必须三样齐全**：选哪一侧（``blood_bank`` / ``bedside``）、裁定人
    工号、裁定理由。只有结论没有理由的裁定，事后没法复核——接口直接拒收。
    """

    request_id: str = Field(min_length=1, description="待裁定请求编号")
    chosen_side: str = Field(
        min_length=1, description="裁定取哪一侧：blood_bank（血库）/ bedside（床旁）"
    )
    adjudicator: str = Field(min_length=1, description="裁定人工号")
    adjudicator_dept: str = Field(default="", description="裁定人科室")
    reason: str = Field(min_length=1, description="裁定理由（必填，事后复核靠它）")


class EscalationRespondIn(BaseModel):
    """升级响应的入参。

    **响应必须两样齐全**：响应人工号与响应结果。响应结果是给下一班与审核岗看
    的结论（「已通知床旁补录」/「该袋已作废」），不能只有「知道了」。
    """

    responder: str = Field(min_length=1, description="响应人工号")
    response: str = Field(min_length=1, description="响应结果（处理结论）")
    dept: str = Field(default="", description="响应人科室")


def _anchor_for(payload: BloodRequestIn) -> SourceAnchor:
    """受理入参的原文锚点。手工受理没有行号，锚在申请单号上。"""
    return SourceAnchor(
        source_kind="manual",
        resource_id=f"受理台 · 用血申请 {payload.request_no}".strip(),
        field_path="request_no",
    )


def _responsible_label(responsible: Any) -> str:
    """责任方文案。**人未定**时只写科室，不留「科室·」这种半截写法。"""
    if responsible is None:
        return ""
    dept = getattr(responsible, "dept", "") or ""
    staff = getattr(responsible, "staff_id", "") or ""
    if dept and staff:
        return f"{dept}·{staff}"
    return dept or staff


def _accept_request(
    store: StreamStore,
    machine: ChainMachine,
    payload: BloodRequestIn,
    settings: Settings,
    wiring: ChainWiring | None = None,
    gate: AdmissionGate | None = None,
    audit_store: AuditChainStore | None = None,
    bus: StreamEventBus | None = None,
) -> dict[str, Any]:
    """受理一条用血申请：准入 → 进链 → 落事件 → 出回执。"""
    now = datetime.now()
    existing = store.get_chain(payload.bag_no)
    if existing is not None:
        raise ServiceError(
            f"袋次 {payload.bag_no} 已在链上（当前环节：{existing.stage or '—'}）",
            code="E_CHAIN_EXISTS",
            status_code=409,
            field_path="bag_no",
            value=payload.bag_no,
            source="受理台 · 在途袋次",
        )

    # —— 准入闸门：超承接能力先拒收，不静默排队 ——
    admission: dict[str, Any] | None = None
    if gate is not None:
        decision = gate.check_admission(
            AdmissionRequest(
                bag_no=payload.bag_no.strip(),
                request_no=payload.request_no.strip(),
                requesting_dept=payload.requesting_dept.strip(),
                priority=payload.priority.strip() or "常规",
                emergency=payload.emergency,
            ),
            at=now,
        )
        admission = decision.to_dict()
        if not decision.admitted:
            # 拒收也要留痕：这条申请没进链，链上看不到它——只有**拒绝台账**
            # 与这条事件说得清「当时按哪一版口径、在途多少、为什么没进来」。
            # 台账行与事件写在**同一个事务**里，不留「有账无事件」的半条。
            rejection = gate.record_rejection(decision, at=now)
            rejection_event = admission_rejected_event(
                payload.bag_no.strip(),
                at=now,
                code=decision.code,
                reason=decision.reason,
                basis=decision.basis,
                in_flight=decision.in_flight,
                limit=decision.limit,
                capacity=decision.capacity,
                emergency=decision.emergency,
                emergency_in_flight=decision.emergency_in_flight,
                rejection_no=rejection.rejection_no,
                request_no=decision.request_no,
                requesting_dept=decision.requesting_dept,
                priority=decision.priority,
                policy_version=decision.policy_version,
                subject=payload.subject.strip(),
                subject_dept=payload.subject_dept.strip(),
                anchor=_anchor_for(payload),
            )
            with store.session() as session, session.begin():
                store.record_admission_rejection(rejection.to_dict(), session=session)
                store.append_events([rejection_event], session=session)
            if bus is not None:
                bus.pump()
            raise ServiceError(
                decision.reason,
                code=decision.code,
                status_code=429,
                field_path="in_flight",
                value=decision.in_flight,
                source="受理台 · 在途袋次承接能力",
                extra={
                    "rejection": rejection.to_dict(),
                    "admission": admission,
                },
            )

    chain = BagChain(bag_no=payload.bag_no.strip())
    chain.source_kind = "manual"
    chain.fields.update(
        {
            "request_no": payload.request_no.strip(),
            "requesting_dept": payload.requesting_dept.strip(),
            "priority": payload.priority.strip() or "常规",
            "emergency": payload.emergency,
            "abo": payload.abo.strip(),
            "rhd": payload.rhd.strip(),
            "volume_ml": payload.volume_ml,
            "product_code": payload.product_code.strip(),
            "crossmatch_result": payload.crossmatch_result.strip(),
            "issued_at": payload.issued_at,
        }
    )
    # 受理瞬间把当时生效的**配置版本**快照到链上：之后院内改配置、升版本号，
    # 这条在途链仍按快照那一版判定口径。
    machine.snapshot_config(chain)
    if payload.admission_no.strip():
        # 住院号只在受理瞬间算哈希，**不落库、不进索引、不进统计口径**
        chain.patient_ref = make_patient_ref(
            payload.admission_no.strip(), settings.ref_salt or DEFAULT_REF_SALT
        )
        # 同时登记进脱敏器：这个住院号此后在本进程里不会再出现在日志、
        # 异常消息或导出物中。
        current_redactor().register(payload.admission_no.strip(), "admission")
    elif payload.patient_ref.strip():
        chain.patient_ref = payload.patient_ref.strip()

    anchor = _anchor_for(payload)
    # 来源报文哈希：同一份受理报文重复到达能被认出（幂等与对账都靠它）
    payload_hash = hash_payload(payload.model_dump())
    outcome = machine.start(
        chain,
        at=now,
        source_anchor=anchor.display(),
        subject=payload.subject.strip(),
    )
    node = chain.stages[-1]
    responsible = node.responsible

    events = [
        request_accepted_event(
            chain.bag_no,
            at=now,
            subject=payload.subject.strip(),
            subject_dept=payload.subject_dept.strip(),
            request_no=chain.request.request_no,
            stage=outcome.stage,
            state=outcome.state.value,
            config_version=machine.version,
            anchor=anchor,
            source_hash=payload_hash,
        ),
        stage_advanced_event(
            chain.bag_no,
            at=now,
            seq=node.seq,
            stage=outcome.stage,
            state=outcome.state.value,
            subject=payload.subject.strip(),
            subject_dept=payload.subject_dept.strip(),
            config_version=machine.version,
            responsible=_responsible_label(responsible),
            due_at=node.due_at,
            anchor=anchor,
            source_hash=payload_hash,
        ),
    ]
    # 链状态、运行态事件与审计记录写进**同一个事务**：三者要么一起成，要么
    # 一起回滚——不留「链推进了但审计记录丢了」的半条状态。
    dispatch_summary: dict[str, Any] | None = None
    sentinel_events: list[StreamEvent] = []
    with store.session() as session, session.begin():
        stored = store.apply_chain(chain, events, at=now, session=session)

        # —— 接线点一：把棒派给下一位责任人 ——
        # 派不出去且**责任通道不可达**（接口挂了）→ 置哨兵；人不在岗（下班）
        # 不是哨兵，那是排班问题。哨兵事件排在受理回执之后，SSE 上屏顺序不乱。
        if wiring is not None:
            dispatch_outcome, sentinel_events = wiring.dispatch_and_watch(
                chain, node.seq, at=now
            )
            dispatch_summary = dispatch_outcome.to_dict()
            if sentinel_events:
                store.append_events(sentinel_events, session=session)
            # 派发会把责任方写回链上当前环节 → 状态得跟着落一次，
            # 否则总览上这一行的「责任人」永远是空的
            store.save_chain(chain, at=now, session=session)

        # —— 审计链：只增不改的那一份凭据 ——
        if audit_store is not None:
            audit_store.apply_transition(
                chain,
                records_from_events(events),
                at=now,
                session=session,
            )
            if sentinel_events:
                audit_store.apply_transition(
                    chain,
                    records_from_events(sentinel_events),
                    at=now,
                    session=session,
                )

    # 登记为在途活链：受理台每隔一会儿要巡检**认领租约**（责任人断线不续租，
    # 棒要收回来）。巡检要的是活链——回收要往链上追加事件、要在环节节点上写
    # 明「待认领：责任人失联」，这些都写在活对象上，落库快照改不动。
    if wiring is not None:
        wiring.track(chain)

    # 事务提交之后才推：连着受理台的浏览器当场就能看见这一环推进。**推的是
    # 已落库的事件**（序号由事件表给出），因此顺序与产生顺序一致。
    if bus is not None:
        bus.pump()

    return {
        "accepted": True,
        "bag_no": chain.bag_no,
        "request_no": chain.request.request_no,
        "requesting_dept": chain.request.requesting_dept,
        "stage": outcome.stage,
        "state": outcome.state.value,
        "seq": node.seq,
        "accepted_at": now.isoformat(sep=" "),
        "due_at": node.due_at.isoformat(sep=" ") if node.due_at else None,
        "config_version": machine.version,
        "patient_ref": chain.patient_ref or "",
        "responsible": _responsible_label(node.responsible),
        "dispatch": dispatch_summary,
        "admission": admission,
        "events": [event.to_dict() for event in stored],
    }


def _render_metrics(store: StreamStore) -> str:
    """Prometheus 文本格式的运行指标。

    标签只到「级别」这一层，不带袋号——袋号是高位基数，进指标标签会把采集端
    打爆。
    """
    lines = [
        "# HELP blood_audit_events_total 已产生的回流事件总数",
        "# TYPE blood_audit_events_total counter",
        f"blood_audit_events_total {store.count_events()}",
        "# HELP blood_audit_requests_accepted_total 已受理的用血申请数",
        "# TYPE blood_audit_requests_accepted_total counter",
        f"blood_audit_requests_accepted_total {store.count_events(KIND_REQUEST_ACCEPTED)}",
        "# HELP blood_audit_chains_in_flight 在途袋次数",
        "# TYPE blood_audit_chains_in_flight gauge",
        f"blood_audit_chains_in_flight {store.chain_count()}",
        "# HELP blood_audit_last_event_seq 最后一条事件的全局序号",
        "# TYPE blood_audit_last_event_seq gauge",
        f"blood_audit_last_event_seq {store.last_seq()}",
        "",
    ]
    return "\n".join(lines)


def register_api_routers(
    app: FastAPI,
    settings: Settings,
    store: StreamStore,
    machine: ChainMachine,
    wiring: ChainWiring | None = None,
    gate: AdmissionGate | None = None,
    audit_store: AuditChainStore | None = None,
    collector: MetricsCollector | None = None,
    health: ChannelHealth | None = None,
    bus: StreamEventBus | None = None,
) -> None:
    """注册业务路由。"""

    resolved_health = health or ChannelHealth()
    # 事件总线：投递层。分组不合并、顺序交付、断线续传、背压不静默丢弃。
    resolved_bus = bus or StreamEventBus(
        store,
        buffer_size=settings.sse_buffer_size,
        resend_limit=settings.sse_resend_limit,
    )

    @app.get("/healthz", summary="存活与就绪探针")
    def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "mode": settings.start_mode,
            "chains_in_flight": store.chain_count(),
            "last_event_seq": store.last_seq(),
            "checked_at": datetime.now().isoformat(sep=" "),
        }

    @app.get("/api/channels", summary="取数通道健康台账")
    def channels() -> dict[str, Any]:
        """三条取数通道此刻的状态。

        受理台的错态面板直接引用这份台账：界面上的「最后成功时间」与
        「已连续失败 N 次」是**服务端记的账**，不是浏览器数出来的——刷新一次
        就没了的数字没法拿去和排障时的运行摘要对账。

        没配置的通道**不算故障**（那是「还没接」），因此只出现在 ``notes``
        里；``degraded`` 列出来的才是眼下真有问题、需要在界面上报出来的。
        """
        snapshot = resolved_health.probe(settings)
        snapshot["degraded"] = resolved_health.degraded_channels()
        snapshot["inbox_dir"] = str(settings.inbox_dir)
        return snapshot

    @app.get("/api/error-codes", summary="全系统错误码总表（码 · 含义 · 处置建议）")
    def error_codes() -> dict[str, Any]:
        """全系统错误码总表。

        **前端与导出物引用同一张表**：错态面板上那句「下一步该做什么」不是
        前端硬编码的文案，是这里发过去的登记内容——码的含义与处置建议只在
        各模块的原表里写一份，这里只做汇总。
        """
        from .audit.error_registry import error_code_payload

        return error_code_payload()

    @app.get("/api/summary", summary="运行摘要（受理 · 闭环 · 漏环 · 告警 · 失败 · 耗时）")
    def run_summary() -> dict[str, Any]:
        """最近一份运行摘要。

        摘要的六个数是**固定口径**（见 :mod:`blood_audit.run_summary`），
        与启动时打印的那段、批处理结束时打印的那段完全一致——三处对得上，
        排障时才不用猜「这两个数为什么不一样」。
        """
        from .run_summary import RunSummary, collect_summary

        latest = getattr(app.state, "last_summary", None)
        current = collect_summary(store, batch="当前累计")
        if isinstance(latest, RunSummary):
            latest_payload = latest.to_dict()
        else:
            # 还没跑过一轮巡检：给当前累计，别让界面拿一个 null 去渲染
            latest_payload = current.to_dict()
        return {
            "latest": latest_payload,
            "current": current.to_dict(),
        }

    @app.get("/metrics", summary="Prometheus 运行指标")
    def metrics() -> Response:
        content = _render_metrics(store)
        if collector is not None:
            content += collector.render()
        return Response(content=content, media_type="text/plain; version=0.0.4")

    @app.post("/api/requests", status_code=201, summary="受理一条用血申请")
    def create_request(payload: BloodRequestIn) -> dict[str, Any]:
        return _accept_request(
            store, machine, payload, settings, wiring, gate, audit_store, resolved_bus
        )

    @app.get("/api/sentinels", summary="哨兵台账（通道可达性 · 受影响袋次）")
    def list_sentinels() -> dict[str, Any]:
        """通道此刻联不联得上，以及哪些袋次正被它们卡着。

        这份账是**服务端记的**：最后成功时间、连续失败次数、触发了多久，都在
        链与探针的账上落着——刷新一次就没了的数字没法拿去和排障时的运行摘要
        对账。受理台「通道不可达」那一块与运维排障读的都是这一份。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，哨兵台账不可用",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        return wiring.sentinel_state()

    @app.post("/api/sentinels/probe", summary="回报一次通道探针结果")
    def report_probe(payload: SentinelProbeIn) -> dict[str, Any]:
        """回报一次探针结果（信息科接口岗与常驻巡检共用这一个入口）。

        * 报**通了** → 解除哨兵，受影响的袋次**重新纳入派发队列**（恢复自愈）；
        * 报**不通** → 连续失败达阈值即置哨兵：总览标红，并按兜底顺序把棒
          切给备用通道；切换动作留痕。

        返回里带着 ``affected``（标红了哪几条）、``switched``（切给了谁）、
        ``requeued``（恢复后哪些重新入队）——不是只回一句「收到」。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，探针回报不可用",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        outcome = wiring.probe_channel(
            payload.channel_id,
            ok=payload.ok,
            reason=payload.reason,
            kind=payload.kind,
        )
        return outcome.to_dict()

    @app.get("/api/chains", summary="在途袋次列表（可筛选 · 可排序 · 可分页）")
    def list_chains(
        include_terminal: bool = False,
        limit: int = 0,
        status: str = "",
        dept: str = "",
        q: str = "",
        remaining_min: int | None = None,
        remaining_max: int | None = None,
        sentinel: bool = False,
        sort: str = "remaining",
        page: int = 1,
        page_size: int = DEFAULT_PAGE_SIZE,
        include_drill: bool = False,
    ) -> dict[str, Any]:
        """在途袋次总览。

        筛选、排序、分页都在**服务端**做：口径只有一份（``console_query``），
        界面透传参数即可。界面自己再筛一遍会出现两套口径——屏上写着「已超时」，
        导出的审核记录里却找不到这一条。

        参数：

        - ``status``：待认领 / 在途 / 待确认 / 已挂起 / 已超时 / 不良反应 /
          已闭环 / 已作废；筛终态（已闭环、已作废）时自动带上终态袋次，
          否则「查看最近已闭环」那条入口会查了个空；
        - ``dept``：申请科室，精确匹配；
        - ``q``：袋号 / 申请单号，模糊匹配；
        - ``remaining_min`` / ``remaining_max``：剩余时限区间，单位**分钟**；
        - ``sentinel``：只留**正被不可达通道卡住**的袋次（早交班第一眼看
          的就是这一批）；
        - ``sort``：``remaining``（最紧急在上，默认）或 ``requested_at``
          （先申请先处理）；
        - ``page`` / ``page_size``：分页，页码从 1 起；
        - ``include_drill``：**默认不含演练袋次**。演练袋次不是真实用血单，
          混在在途清单里会误导早交班；迎检当天要看演练现场时显式打开。
        """
        now = datetime.now()
        with_terminal = include_terminal or status in TERMINAL_STATUSES
        snapshots = store.load_chains(
            include_terminal=with_terminal, include_drill=include_drill
        )
        items = [item.to_dict(now) for item in snapshots]
        try:
            matched = filter_items(
                items,
                status=status,
                dept=dept,
                q=q,
                remaining_min=remaining_min,
                remaining_max=remaining_max,
                sentinel_only=sentinel,
            )
            ordered = sort_items(matched, sort=sort)
            page_items, page_meta = paginate(ordered, page=page, page_size=page_size)
        except QueryError as exc:
            raise ServiceError(
                exc.message,
                code="E_QUERY_INVALID",
                status_code=400,
                field_path=exc.field_path,
                value=exc.value,
                source="受理台 · 总览表查询",
            )
        if limit and int(limit) > 0:
            page_items = page_items[: int(limit)]
        return {
            "count": len(page_items),
            "total": page_meta["total"],
            "page": page_meta["page"],
            "pages": page_meta["pages"],
            "page_size": page_meta["page_size"],
            "sort": sort,
            "filters": {
                "status": status,
                "dept": dept,
                "q": q,
                "remaining_min": remaining_min,
                "remaining_max": remaining_max,
                "sentinel": sentinel,
                "include_terminal": with_terminal,
            },
            "chains": page_items,
        }

    @app.get("/api/missed", summary="当前漏环（超时限的环节）")
    def list_missed() -> dict[str, Any]:
        """超了时的环节：按环节序号依次列出，**急救单列**。

        漏环由常驻巡检持续判（判过的写进事件链，不再重复上屏）；这个端点给
        的是**此刻**的判定结论，供审核岗与运维直接查——它只读，不写事件。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，漏环判定不可用",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        duty = wiring.duty
        resolver = duty_resolver(duty) if duty is not None else None
        now = datetime.now()
        items: list[dict[str, Any]] = []
        emergency = 0
        for chain in wiring.live_chains():
            verdict = judge_missed(
                chain,
                machine.config_for(chain),
                now=now,
                resolver=resolver,
                registry=machine.registry,
                emit=False,
            )
            for item in verdict.missed:
                items.append(item.to_dict())
                if item.emergency:
                    emergency += 1
        items.sort(key=lambda item: (item["seq"], item["bag_no"]))
        return {
            "count": len(items),
            "emergency": emergency,
            "regular": len(items) - emergency,
            "missed": items,
        }

    @app.get("/api/stages", summary="九环节配置（版本化）")
    def list_stages() -> dict[str, Any]:
        """环节清单与时限。

        受理台的时间线**按配置顺序**渲染九环节，而不是把链上走过的几个环节
        按顺序拼一拼——没走到的环节也要占位，否则审核岗看不出「还差哪一环」。
        """
        payload = machine.config.to_dict()
        registry = machine.registry
        if registry is not None:
            payload["registry"] = registry.to_dict()
            payload["diff"] = registry.diff().to_dict()
        return payload

    @app.get("/api/chains/{bag_no}", summary="单个袋次详情")
    def get_chain(bag_no: str) -> dict[str, Any]:
        snapshot = store.get_chain(bag_no)
        if snapshot is None:
            raise ServiceError(
                f"找不到袋次 {bag_no}",
                code="E_CHAIN_NOT_FOUND",
                status_code=404,
                field_path="bag_no",
                value=bag_no,
                source="受理台 · 袋链状态",
            )
        payload = dict(snapshot.payload)
        return {
            "summary": snapshot.to_dict(),
            "stages": payload.get("stages", []),
            "events": payload.get("events", []),
            "issues": payload.get("issues", []),
        }

    @app.get("/api/chains/{bag_no}/claim", summary="当前认领与租约")
    def get_claim(bag_no: str) -> dict[str, Any]:
        """这一环现在在谁手上、租约还剩多久。

        受理台「谁接了、几点、还剩多久」那一格就是这份账。**没人认领时返回
        ``claim: null``**，不报错——「还没人接」是常态，不是故障。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，认领租约不可查",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        claim = wiring.claim_lease(bag_no)
        return {
            "bag_no": bag_no,
            "claim": claim,
            "lease_policy": wiring.dispatcher.lease_policy.to_dict(),
        }

    @app.post("/api/chains/{bag_no}/claim/renew", summary="续租（心跳）")
    def renew_claim(bag_no: str, payload: ClaimActionIn) -> dict[str, Any]:
        """责任方处理中按周期续一次租约。

        **续租失败即视为失联**：租约已过期时返回 409 与固定码
        ``E_LEASE_EXPIRED``，受理台随即把这一环标红并交兜底路由接手。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，认领租约不可续",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        outcome = wiring.renew_claim(bag_no, payload.staff_id)
        if not outcome.ok:
            raise ServiceError(
                outcome.reason,
                code=outcome.code,
                status_code=409,
                field_path=f"chains/{bag_no}/claim",
                value=payload.staff_id,
                source=LEASE_ERROR_CODES.get(outcome.code, {}).get("含义", ""),
            )
        return outcome.to_dict()

    @app.post("/api/chains/{bag_no}/claim/release", summary="释放认领")
    def release_claim(bag_no: str, payload: ClaimActionIn) -> dict[str, Any]:
        """把这一环的认领交出去（环节做完、链作废、交班）。

        **释放也留痕**：前一责任人工号、租约时长与释放原因写进事件链。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，认领租约不可释放",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        released = wiring.release_claim(
            bag_no,
            payload.staff_id,
            reason=payload.reason or "责任方主动释放",
        )
        if not released:
            raise ServiceError(
                f"袋次 {bag_no} 当前没有生效的认领，无需释放",
                code="E_LEASE_NOT_FOUND",
                status_code=409,
                field_path=f"chains/{bag_no}/claim",
                value=bag_no,
                source=LEASE_ERROR_CODES["E_LEASE_NOT_FOUND"]["含义"],
            )
        return {"bag_no": bag_no, "released": True, "reason": payload.reason}

    @app.get("/api/adjudications", summary="待裁定的跨段口径冲突")
    def list_adjudications(bag_no: str = "") -> dict[str, Any]:
        """血库与床旁两套记录对不上、等人裁定的那几条。

        审核岗在这一页上看到的是「哪袋血、哪一环、两边各说了什么、等谁裁」。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，裁定台账不可查",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        return wiring.adjudications.to_dict(bag_no)

    @app.post("/api/chains/{bag_no}/adjudicate", summary="人工裁定跨段口径冲突")
    def adjudicate_chain(bag_no: str, payload: AdjudicationIn) -> dict[str, Any]:
        """把选中的那一份写回链上，记裁定人、时间与理由。

        裁定前这一环**不推进**；裁定后冲突解除，链继续往前走。同一条冲突
        重复裁定会被拒（409）。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，裁定不可提交",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        try:
            outcome = wiring.adjudicate(
                bag_no,
                payload.request_id,
                chosen_side=payload.chosen_side,
                adjudicator=payload.adjudicator,
                adjudicator_dept=payload.adjudicator_dept,
                reason=payload.reason,
            )
        except AdjudicationError as exc:
            raise ServiceError(
                str(exc),
                code=exc.code,
                status_code=409,
                field_path=exc.field_path or "adjudicate",
                value=exc.value,
                source=ADJUDICATION_CODES.get(exc.code, {}).get("处置", ""),
            ) from exc
        return outcome.to_dict()

    @app.get("/api/admissions/rejections", summary="准入拒收台账（可复核）")
    def list_admission_rejections(
        limit: int = 50,
        emergency_only: bool = False,
        bag_no: str = "",
    ) -> dict[str, Any]:
        """被拒收的那些申请：为什么没进来。

        拒收的申请**不在链上**——链上看不到它。审核岗要回答「这条为什么没
        进来」时，看的就是这本台账：**依据**（按哪一版口径、上限多少）、
        **当时的在途数**、**被拒袋号**，三样齐全。
        """
        rows = store.list_admission_rejections(
            limit=max(1, min(int(limit), 500)),
            emergency_only=bool(emergency_only),
            bag_no=bag_no.strip(),
        )
        policy = gate.policy if gate is not None else None
        return {
            "count": len(rows),
            "rejections": rows,
            "policy_version": (
                policy.version if policy is not None else settings.admission_policy_version
            ),
            "capacity": (
                policy.capacity if policy is not None else settings.admission_capacity
            ),
            "emergency_capacity": (
                policy.emergency_capacity
                if policy is not None
                else settings.emergency_capacity
            ),
            "in_flight": store.chain_count(),
        }

    @app.get("/api/escalations", summary="升级台账（告警没人管时往上找）")
    def list_escalations(status: str = "", bag_no: str = "") -> dict[str, Any]:
        """升级台账：哪条漏环升到了第几级、发给谁、多久没响应、关没关。

        审核岗在这一页上看到的是「这条环超时了没人管，已经升到谁那儿了」。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，升级台账不可查",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        ledger = wiring.escalation_state()
        cases = list(ledger.get("cases") or [])
        if status:
            cases = [item for item in cases if item.get("status") == status]
        if bag_no:
            cases = [item for item in cases if item.get("bag_no") == bag_no]
        ledger["cases"] = cases
        ledger["total"] = len(cases)
        ledger["open"] = len([item for item in cases if item.get("status") == "open"])
        ledger["closed"] = len(
            [item for item in cases if item.get("status") != "open"]
        )
        return ledger

    @app.post(
        "/api/escalations/{escalation_id}/respond",
        summary="响应升级（接收方确认或处理完成）",
    )
    def respond_escalation(escalation_id: str, payload: EscalationRespondIn) -> dict[str, Any]:
        """接收方响应：记响应人与响应结果，**关闭这条升级**。

        响应正文不能为空——只有「知道了」没有结论的响应，事后没法复核。
        已关闭的升级重复响应会被拒（409）。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，升级不可响应",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        try:
            outcome = wiring.respond_escalation(
                escalation_id,
                responder=payload.responder,
                response=payload.response,
                dept=payload.dept,
            )
        except EscalationError as exc:
            status_code = 404 if exc.code == "E_ESCALATION_NOT_FOUND" else 409
            raise ServiceError(
                str(exc),
                code=exc.code,
                status_code=status_code,
                field_path=exc.field_path or "escalation",
                value=exc.value,
                source=ESCALATION_ERROR_CODES.get(exc.code, {}).get("处置", ""),
            ) from exc
        return outcome.to_dict()

    @app.get(
        "/api/notifications",
        summary="告警出站台账（发到院内消息群的那几条）",
    )
    def list_notifications(bag_no: str = "") -> dict[str, Any]:
        """告警出站台账：发了几条、合并了几条、转投了几条、失败了几条。

        **「失败必须看得见」**：屏上那一行标红不等于责任科室知道了——只有
        真的发出去（``sent`` / ``diverted``）才算送到。这份台账给出主通道与
        备份通道各自的连续失败次数、最后成功时间与置哨兵状态。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，告警出站台账不可查",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        ledger = wiring.notify_state()
        records = list(ledger.get("records") or [])
        if bag_no:
            records = [item for item in records if item.get("bag_no") == bag_no]
        ledger["records"] = records
        ledger["total"] = len(records)
        ledger["error_codes"] = NOTIFY_ERROR_CODES
        return ledger

    @app.get(
        "/api/writeback/pending",
        summary="写回待办队列（欠着的写回：等重试的 / 等人工的）",
    )
    def list_pending_writeback(status: str = "") -> dict[str, Any]:
        """写回待办队列：**欠了多少、欠了多久、为什么欠、接下来谁管**。

        写回失败若只是记一笔日志，这条链就永远欠着一次写回，而链已经走到
        输后管理、屏上看着「快闭环了」——审核岗看不出它欠账，病案里却永远
        缺这条记录。这份台账把欠账摊开：

        * ``pending`` —— 等自动重试（超时会自己重发）；
        * ``manual`` —— 自动重试用尽，**转人工处理队列**；
        * ``failed`` —— 4xx 字段校验失败，**重试没有意义**，要改报文。
        """
        if wiring is None:
            raise ServiceError(
                "受理台未接线，写回待办队列不可查",
                code="E_SERVICE",
                status_code=503,
                field_path="wiring",
                value="",
                source="受理台 · 接线层",
            )
        stats = wiring.pending_queue.stats()
        if status:
            stats["items"] = [
                item for item in stats["items"] if item.get("status") == status
            ]
        stats["error_codes"] = PENDING_ERROR_CODES
        return stats

    @app.get("/events", summary="按序号补发事件")
    def events_after(after: int = 0, limit: int = 200) -> dict[str, Any]:
        if after < 0:
            raise ServiceError(
                "补发起点 after 只能是不小于 0 的整数",
                code="E_EVENT_RANGE_INVALID",
                status_code=400,
                field_path="after",
                value=after,
                source="受理台 · 事件补发",
            )
        events = store.events_after(after, limit=limit)
        return {
            "count": len(events),
            "last_seq": events[-1].seq if events else after,
            "events": [event.to_dict() for event in events],
        }

    @app.get("/events/stream", summary="实时事件流（SSE）")
    async def event_stream(request: Request, after: int = 0) -> StreamingResponse:
        """实时事件流。

        **断线续传**：浏览器重连时自动带上 ``Last-Event-ID``（上一条事件的
        全局序号），服务端只补发之后的事件；地址栏上的 ``after`` 与它取大，
        两个口子给同一个序号，不会各补各的。
        """
        last_event_id = request.headers.get("last-event-id", "")
        if last_event_id.strip().isdigit():
            after = max(after, int(last_event_id.strip()))
        return StreamingResponse(
            _sse_generator(request, store, after, bus=resolved_bus),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )


async def _sse_generator(
    request: Request,
    store: StreamStore,
    after: int,
    bus: StreamEventBus | None = None,
):
    """SSE 帧生成器。

    事件由**事件总线**按序推送：同一分组内的多个事件**逐条**送达（不合并）；
    每帧带 ``id: <seq>``，浏览器的 ``Last-Event-ID`` 与断线补发接口
    ``/events?after=`` 用的是同一个序号。

    总线把「已落库但还没推出去」的事件补齐（巡检写的事件走这条路），因此
    漏环告警、租约回收这类由巡检产生的事件也能实时上屏。
    """
    resolved_bus = bus or getattr(store, "bus", None) or StreamEventBus(store)
    subscriber = resolved_bus.subscribe(after)
    last_beat = time.monotonic()
    try:
        while True:
            if await request.is_disconnected():
                return
            frames = subscriber.drain()
            if not frames:
                # 没有新帧：从事件表把新增的事件按序推给所有订阅者。
                await run_in_threadpool(resolved_bus.pump)
                frames = subscriber.drain()
            for frame in frames:
                yield render_sse_frame(frame)
            if not frames and (time.monotonic() - last_beat) >= SSE_KEEPALIVE_INTERVAL:
                last_beat = time.monotonic()
                yield ": keep-alive\n\n"
            await asyncio.sleep(SSE_POLL_INTERVAL)
    finally:
        resolved_bus.unsubscribe(subscriber)


def init_exception_handler(app: FastAPI) -> None:
    """统一异常处理：错误对象回给前端，带码、带字段路径、带值回显。

    **回给前端的错误消息与值回显都已经过脱敏器**（受理层构造错误对象时就
    过了）：错误对象带值回显是现场定位问题的关键，但那一格有可能正好是患者
    姓名，不能原样挂到浏览器上。
    """

    @app.exception_handler(ServiceError)
    async def _service_error(_request: Request, exc: ServiceError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_dict())

    @app.exception_handler(LeaseError)
    async def _lease_error(_request: Request, exc: LeaseError) -> JSONResponse:
        """认领租约层的拒绝：409，带固定码与处置建议。

        租约过期、持租约的不是你——都是「这一环现在不归你写」，不是系统故障。
        """
        payload = exc.to_dict()
        payload["status_code"] = 409
        payload["disposition"] = LEASE_ERROR_CODES.get(exc.code, {}).get("处置", "")
        return JSONResponse(status_code=409, content=payload)

    @app.exception_handler(IngestError)
    async def _ingest_error(_request: Request, exc: IngestError) -> JSONResponse:
        return JSONResponse(status_code=400, content=exc.to_dict())

    @app.exception_handler(EscalationError)
    async def _escalation_error(_request: Request, exc: EscalationError) -> JSONResponse:
        """升级层的拒绝：409，带固定码与处置建议。

        升级单不存在、已关闭、响应没写结果——都是「这条升级现在不能这么处理」，
        不是系统故障。
        """
        payload = exc.to_dict()
        payload["status_code"] = 409
        payload["disposition"] = ESCALATION_ERROR_CODES.get(exc.code, {}).get("处置", "")
        return JSONResponse(status_code=409, content=payload)

    @app.exception_handler(Exception)
    async def _unhandled(_request: Request, exc: Exception) -> JSONResponse:
        """兜底：未归类的异常也只回一句脱敏后的话。

        不回堆栈、不回原始报文——回给浏览器的东西要么是业务结论，要么是
        一个固定错误码加一句处置办法。
        """
        return JSONResponse(
            status_code=500,
            content={
                "code": "E_INTERNAL",
                "message": scrub_exception(exc),
                "field_path": "",
                "value": None,
                "expected": None,
                "target_type": "",
                "source": "",
                "bag_no": "",
            },
        )


def init_entrypoints_middleware(app: FastAPI) -> None:
    """请求中间件：给每个请求打一个可追溯的请求号，并记录耗时。"""

    @app.middleware("http")
    async def _request_id(request: Request, call_next):
        request_id = request.headers.get("x-request-id") or f"req-{int(time.time() * 1000)}"
        started = time.monotonic()
        response = await call_next(request)
        response.headers["x-request-id"] = request_id
        response.headers["x-elapsed-ms"] = f"{(time.monotonic() - started) * 1000:.1f}"
        return response


def build_app(
    settings: Settings | None = None,
    *,
    store: StreamStore | None = None,
    machine: ChainMachine | None = None,
    wiring: ChainWiring | None = None,
    gate: AdmissionGate | None = None,
    audit_store: AuditChainStore | None = None,
    health: ChannelHealth | None = None,
) -> FastAPI:
    """装配受理台应用。

    装配顺序与源产品的常驻受理入口同构：先注册业务路由，再挂异常处理与
    中间件，最后挂静态资源。

    **接线层（:class:`ChainWiring`）也在这一步装好**：责任通道注册表、派发
    器与出站投递口都在里面，受理台受理一条申请时会顺着它把棒派出去，并
    在责任通道不可达时置哨兵。写回地址与令牌**从环境变量读**（配置层已经
    认这两个位），源码里不留凭据字面量。

    **准入闸门（:class:`AdmissionGate`）也在这一步装好**：在途袋次超过输血科
    承接能力时，接口**先拒收并给出明确原因**（当前在途数 + 上限 + 找谁），
    而不是让申请静静躺在队列里等。急救用血走优先队列（插队 + 缩短时限 +
    豁免前置审批，依据 R3）。
    """
    resolved_settings = settings or load_settings()
    resolved_store = store or StreamStore(resolved_settings.audit_db_url)
    # 环节配置的**版本注册表**：当前生效的一版 + 历史归档 + 制度基线。
    # 有了它，在途链按受理时快照的版本判定——院里改了环节配置，不影响已经
    # 跑了一半的链。
    stage_config_path = Path(resolved_settings.stage_config_path)
    if not stage_config_path.exists():
        # 配置里的路径是相对项目根写的；服务从别的目录起时退回包内默认位置
        stage_config_path = DEFAULT_STAGES_PATH
    stage_registry = load_stage_registry(stage_config_path)
    resolved_machine = machine or ChainMachine(
        stage_registry.current,
        # 急救用血豁免前置审批（R3）：急救等不得签字走完，链不能因此停住。
        # 豁免本身**留痕**——节点备注与事件链里都写明依据，事后可查。
        exempt_emergency_confirmation=True,
    )
    # 外部传入的状态机也要挂上注册表，否则快照口径用不上
    resolved_machine.attach_registry(stage_registry)
    # 审计链与运行态事件流**共用同一个引擎**——共用连接池，才能把链状态、
    # 运行态事件与审计记录写进同一个事务。
    resolved_audit = audit_store or AuditChainStore(engine=resolved_store.engine)
    if wiring is None:
        # 注册表只建一份：派发器与接线层看的必须是**同一张**通道表，
        # 否则派发说「有人在线」、哨兵说「通道不可达」，两边对不上。
        registry = default_registry()
        # 值班表：责任方跟班次走。派发前按当前时刻刷新注册表——白班下班了，
        # 夜班的人自然接手；此刻没人值班，这一环停在原地标红（等兜底路由）。
        duty = load_duty_table(resolved_settings.duty_table_path)
        duty.refresh_registry(registry, datetime.now())
        route_table = load_route_table()
        dispatcher = Dispatcher(
            registry,
            route_table,
            duty_resolver=duty.resolver(),
            lease_policy=LeasePolicy(
                default_lease_seconds=resolved_settings.lease_default_seconds,
                min_lease_seconds=resolved_settings.lease_min_seconds,
                max_lease_seconds=resolved_settings.lease_max_seconds,
                heartbeat_seconds=resolved_settings.lease_heartbeat_seconds,
            ),
            # 租约时长随环节时限取：环节多久要走完，租约就多久不续就回收
            deadline_resolver=_deadline_resolver(resolved_machine),
        )
        # 兜底路由：没人可派时按阶梯逐跳找人（备份人 → 同梯队其他班次 →
        # 输血科值班岗），每跳留痕，连续两跳无人认领即升级。**不静默等待**。
        fallback = FallbackRouter(
            registry,
            duty,
            route_table,
            dispatcher,
            config=load_fallback_config(resolved_settings.fallback_config_path),
        )
        # 三级升级链：护士长 → 输血科 → 医务科。漏环判出来与兜底无人认领都走
        # 这一条，超时未响应自动升下一级，响应即关闭。
        escalation = EscalationChain(
            config=load_escalation_config(resolved_settings.escalation_config_path),
            duty_table=duty,
        )
        # 告警出站（出站 ⑤）：漏环与超时告警真的发到院内消息群。**凭据从环境
        # 变量读**（WECOM_WEBHOOK / BLOOD_NOTIFY_BACKUP_WEBHOOK），源码里不留
        # 地址字面量；限频窗口、连续失败阈值、受理台链接基址也都走配置。
        notifier = Notifier(
            Deliverer(HttpOutboundTransport()),
            resolved_settings.get("WECOM_WEBHOOK"),
            backup_webhook_url=resolved_settings.notify_backup_webhook,
            window_seconds=resolved_settings.notify_window_seconds,
            failure_threshold=resolved_settings.notify_failure_threshold,
            probe=LivenessProbe(threshold=resolved_settings.notify_failure_threshold),
            console_base_url=resolved_settings.console_base_url,
            log_path=resolved_settings.notify_log_path,
        )
        wiring = ChainWiring(
            machine=resolved_machine,
            dispatcher=dispatcher,
            registry=registry,
            deliverer=Deliverer(HttpOutboundTransport()),
            store=resolved_store,
            audit_store=resolved_audit,
            emr_base_url=resolved_settings.get("EMR_BASE_URL"),
            emr_token=resolved_settings.get("EMR_API_TOKEN"),
            duty=duty,
            fallback=fallback,
            sentinel_threshold=resolved_settings.sentinel_threshold,
            escalation=escalation,
            notifier=notifier,
            # 写回待办队列：失败的那一笔进队列按指数退避重试。**落库**——
            # 受理台是常驻服务，重启一次就丢掉待办等于把「写回失败」变成
            # 「静默丢失」。
            pending_queue=PendingWritebackQueue(
                policy=RetryPolicy(
                    base_seconds=resolved_settings.writeback_retry_base_seconds,
                    cap_seconds=resolved_settings.writeback_retry_cap_seconds,
                    max_retries=resolved_settings.writeback_max_retries,
                    jitter_ratio=resolved_settings.writeback_retry_jitter_ratio,
                ),
                store=resolved_store,
            ),
        )
        # 进程重启后欠账还在：把落库的待办读回队列。
        wiring.pending_queue.load_from_store()
    resolved_wiring = wiring
    resolved_gate = gate or AdmissionGate(
        AdmissionPolicy(
            capacity=resolved_settings.admission_capacity,
            emergency_capacity=resolved_settings.emergency_capacity,
            version=resolved_settings.admission_policy_version,
        ),
        # 在途数取自袋链状态表：已闭环与已作废的不算在途
        in_flight_provider=lambda: resolved_store.chain_count(),
        config=resolved_machine.config,
        # 拒绝台账（只增不改）。台账**不接落库钩子**——受理路径要把台账行与
        # 拒收事件写在同一个事务里，由受理路径拿同一条凭据去落，避免「有账
        # 无事件」的半条记录。
        ledger=AdmissionRejectionLedger(
            version=resolved_settings.admission_policy_version
        ),
    )
    # 事件总线（投递层）：分组不合并、顺序交付、断线续传、背压不静默丢弃。
    # 缓冲深度与补发上界走环境变量，院里网络差时可调小补发上界、调大缓冲。
    bus = StreamEventBus(
        resolved_store,
        buffer_size=resolved_settings.sse_buffer_size,
        resend_limit=resolved_settings.sse_resend_limit,
    )
    # 指标从只增不改的事件链**重算**：进程重启后数字不归零，也不会因为漏了
    # 一次计数而永远错下去。实时通道的投递丢弃数是**运行期事实**，从总线
    # 的账上取（事件链里没有它——被挤掉的是投递，事件本身还在表里）。
    collector = MetricsCollector(
        resolved_store,
        stream_stats=bus.stats,
        # 写回待办队列的积压（深度与最老等待时长）也进指标：欠了多少写回
        # 不能只在接口里看得到，院里的监控采集端也要抓得到。
        pending_stats=resolved_wiring.pending_queue.stats,
    )
    # 取数通道健康台账：受理台错态面板的「最后成功时间 / 已连续失败 N 次」
    # 就是这份账。与取数路由共用同一份实例，别各记各的。
    resolved_health = health or ChannelHealth(
        primary=resolved_settings.ingest_primary,
        fallback=resolved_settings.ingest_fallback,
    )

    app = FastAPI(
        title="临床用血审核闭环系统 · 受理台",
        description=(
            "输血科受理台：用血申请进链、九环节推进、漏环告警与回写结果的"
            "常驻服务。CLI 只作运维通道。",
        ),
        version="0.1.0",
    )
    app.state.settings = resolved_settings
    app.state.store = resolved_store
    app.state.machine = resolved_machine
    app.state.wiring = resolved_wiring
    app.state.gate = resolved_gate
    app.state.audit_store = resolved_audit
    app.state.metrics = collector
    app.state.channel_health = resolved_health
    app.state.bus = bus
    # 值班表：漏环归属要靠它解析「此刻该催谁」（接不上时只归属到科室、
    # 注明人未定，不猜人）。
    app.state.duty = resolved_wiring.duty
    # 三级升级链：告警没人管时往上找（护士长 → 输血科 → 医务科）。
    app.state.escalation = resolved_wiring.escalation
    # 告警出站（出站 ⑤）：漏环与超时真的发到院内消息群；限频、失败与转投
    # 备份通道都在这里记账。
    app.state.notifier = resolved_wiring.notifier
    # 结构化日志（JSON 行）与最近一份运行摘要。排障时先看这两样：日志说
    # 「刚才发生了什么」，摘要说「这一轮总共发生了什么」。
    app.state.logger = get_logger("serve")
    app.state.last_summary = None

    register_api_routers(
        app,
        resolved_settings,
        resolved_store,
        resolved_machine,
        resolved_wiring,
        resolved_gate,
        resolved_audit,
        collector,
        resolved_health,
        bus,
    )
    init_exception_handler(app)
    init_entrypoints_middleware(app)

    # 常驻巡检：把**租约已到期**的认领收回来（责任人断线不续租，棒要收回）。
    # 巡检是常驻服务的固定动作，不是「跑一次就退」的脚本——它一直在跑。
    async def _start_sweeper() -> None:
        app.state.lease_task = asyncio.create_task(_lease_sweeper(app))
        app.state.missed_task = asyncio.create_task(_missed_sweeper(app))
        app.state.escalation_task = asyncio.create_task(_escalation_sweeper(app))
        app.state.writeback_task = asyncio.create_task(_writeback_sweeper(app))

    async def _stop_sweeper() -> None:
        for name in ("lease_task", "missed_task", "escalation_task", "writeback_task"):
            task = getattr(app.state, name, None)
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

    app.router.add_event_handler("startup", _start_sweeper)
    app.router.add_event_handler("shutdown", _stop_sweeper)

    @app.get("/", include_in_schema=False)
    def _root() -> RedirectResponse:
        return RedirectResponse(url="/console/")

    @app.get("/tokens.css", include_in_schema=False)
    def _tokens_css() -> Response:
        """设计令牌（唯一真源在项目根 tokens.css）。

        受理台的样式表用 ``/tokens.css`` 取令牌：受理台挂在 ``/console/``
        下面，相对路径会被前缀带偏，绝对路径才不会。
        """
        path = tokens_css_path()
        if path is None:
            return Response(
                "/* 未找到设计令牌文件：请把环境变量 BLOOD_TOKENS_PATH 指向"
                "项目根的 tokens.css */",
                media_type="text/css",
                status_code=404,
            )
        return Response(path.read_text(encoding="utf-8"), media_type="text/css")

    if WEB_DIR.is_dir():
        app.mount(
            "/console", StaticFiles(directory=str(WEB_DIR), html=True), name="console"
        )
    return app


def _deadline_resolver(machine: ChainMachine):
    """环节时限解析钩子：给派发器算租约长度用。

    租约时长**随环节时限取**——两把尺子必须一致，否则「时限按 30 分钟算、
    租约按 15 分钟算」，现场看到的到期时间对不上。查不到环节就返回 0
    （派发器会落回缺省租约），不猜。
    """

    def resolve(chain: BagChain, seq: int) -> int:
        try:
            spec = machine.config.by_seq(seq)
        except Exception:  # pragma: no cover - 配置与链不同步时的护栏
            return 0
        return deadline_seconds(chain, spec)

    return resolve


def _emit_sweep_summary(
    app: FastAPI,
    batch: str,
    counts: dict[str, int],
    *,
    elapsed_seconds: float = 0.0,
    notes: tuple[str, ...] = (),
) -> None:
    """巡检一轮结束：出一份运行摘要（屏上 + 日志 + 终端）。

    **一轮巡检就是一次批处理**：固定的动作、固定的口径。摘要让人一眼看出
    「这一轮捞出几条漏环、发出几条告警、有没有失败」，不用翻日志。
    """
    from .run_summary import RunSummary

    summary = RunSummary(batch=batch, elapsed_seconds=elapsed_seconds, notes=notes, **counts)
    app.state.last_summary = summary
    logger = getattr(app.state, "logger", None)
    if logger is not None:
        logger.info("serve.summary", **summary.to_log_fields())
    print(summary.to_text(), file=sys.stdout, flush=True)


def _event_counter(store: Any, kind: str) -> int:
    try:
        return int(store.count_events(kind))
    except Exception:  # pragma: no cover - 台账不可用时按 0 计
        return 0


async def _lease_sweeper(app: FastAPI) -> None:
    """常驻巡检：把**租约已到期**的认领收回来。

    责任人领了活就断线，锁会永远挂着——这一环在总览上看着「有人在做」，实际
    没人做，漏环也一直没人负责。巡检把到期的租约收回来：棒回到待认领，事件
    链记一条「责任人失联」，屏上当场标红，兜底路由接手（任务 24）。

    **巡检失败不拖垮服务**：单次异常记一行就跳过下一轮，服务继续跑。
    """
    wiring = app.state.wiring
    interval = float(getattr(app.state.settings, "lease_sweep_seconds", LEASE_SWEEP_INTERVAL))
    while True:
        try:
            await asyncio.sleep(interval)
            chains = wiring.live_chains()
            if not chains:
                continue
            events = await run_in_threadpool(wiring.sweep_expired_leases, chains)
            for event in events:
                detail = event.detail if isinstance(event, StreamEvent) else {}
                print(
                    "[认领租约] 回收："
                    f"{event.bag_no} 第 {detail.get('seq', '?')} 环 "
                    f"{detail.get('previous_dept', '')}·{detail.get('previous_staff_id', '')} "
                    f"租约 {detail.get('lease_seconds', 0)} 秒到期未续 → 待认领",
                    file=sys.stdout,
                )
            _emit_sweep_summary(
                app,
                "巡检一轮（认领租约）",
                {"alerts": len(events)},
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - 巡检自身出错不拖垮服务
            print(f"[认领租约] 巡检本轮出错，已跳过：{exc}", file=sys.stderr)


async def _missed_sweeper(app: FastAPI) -> None:
    """常驻巡检：把**超了时**的环节判成漏环，当场报到责任科室。

    租约巡检管「领了活的人还在不在」，漏环巡检管「这一环到底有没有按时
    做完」——两件事缺一不可：人还在但没做完，是漏环；人没了，是租约到期。

    **同一环节只判一次**：判过的写进事件链，重复巡检不刷屏。
    **巡检失败不拖垮服务**：单次异常记一行就跳过下一轮。
    """
    wiring = app.state.wiring
    interval = float(
        getattr(app.state.settings, "missed_sweep_seconds", MISSED_SWEEP_INTERVAL)
    )
    resolver = None
    duty = getattr(app.state, "duty", None)
    if duty is not None:
        resolver = duty_resolver(duty)
    while True:
        try:
            await asyncio.sleep(interval)
            chains = wiring.live_chains()
            if not chains:
                continue
            store = getattr(app.state, "store", None)
            before_missed = _event_counter(store, KIND_MISSED_RING)
            before_alerts = _event_counter(store, KIND_NOTIFY_SENT)
            verdicts = await run_in_threadpool(
                wiring.sweep_missed_stages, chains, resolver=resolver
            )
            for verdict in verdicts:
                for item in verdict.missed:
                    who = (
                        f"{item.dept}·{item.staff_id}"
                        if item.staff_id.strip()
                        else f"{item.dept}（当班人未定）"
                    )
                    print(
                        "[漏环] "
                        f"{item.bag_no} 第 {item.seq} 环「{item.stage}」"
                        f"超时 {item.overdue_minutes} 分钟 → {who}",
                        file=sys.stdout,
                    )
            _emit_sweep_summary(
                app,
                "巡检一轮（漏环）",
                {
                    "missed": _event_counter(store, KIND_MISSED_RING) - before_missed,
                    "alerts": _event_counter(store, KIND_NOTIFY_SENT) - before_alerts,
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - 巡检自身出错不拖垮服务
            print(f"[漏环] 巡检本轮出错，已跳过：{exc}", file=sys.stderr)


async def _escalation_sweeper(app: FastAPI) -> None:
    """常驻巡检：把**超时未响应**的升级单升到下一级。

    升级链的时限是分钟级的（护士长 15 分钟、输血科 30 分钟、医务科 60 分钟），
    巡检间隔必须比最短时限细，否则「该升了」会拖到下一轮才升。

    **已到最高一级不再往上**（没有第四级），升级单保持开着等人处理——
    不静默丢弃。
    **巡检失败不拖垮服务**：单次异常记一行就跳过下一轮。
    """
    wiring = app.state.wiring
    interval = float(
        getattr(app.state.settings, "escalation_sweep_seconds", ESCALATION_SWEEP_INTERVAL)
    )
    while True:
        try:
            await asyncio.sleep(interval)
            chains = wiring.live_chains()
            if not chains:
                continue
            events = await run_in_threadpool(wiring.sweep_escalations, chains)
            for event in events:
                detail = event.detail if isinstance(event, StreamEvent) else {}
                print(
                    "[升级] "
                    f"{event.bag_no} 第 {detail.get('stage') or '本环'} → "
                    f"第 {detail.get('level')} 级 "
                    f"{detail.get('label') or ''}（{detail.get('to_dept') or ''}）"
                    f" · {detail.get('action') or ''}",
                    file=sys.stdout,
                )
            _emit_sweep_summary(
                app,
                "巡检一轮（升级）",
                {"alerts": len(events)},
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - 巡检自身出错不拖垮服务
            print(f"[升级] 巡检本轮出错，已跳过：{exc}", file=sys.stderr)


async def _writeback_sweeper(app: FastAPI) -> None:
    """常驻巡检：把**到点该重发**的写回发出去（指数退避）。

    退避间隔是分钟到小时级的（基准 30 秒，按 2 的幂次往上推），巡检间隔
    必须比最短间隔细，否则「该重发了」会拖到下一轮。默认 60 秒一轮。

    **巡检失败不拖垮服务**：单次异常记一行就跳过下一轮——一次写回失败不
    该让整台受理台停下来。
    """
    wiring = app.state.wiring
    interval = float(
        getattr(
            app.state.settings, "writeback_retry_sweep_seconds", WRITEBACK_SWEEP_INTERVAL
        )
    )
    while True:
        try:
            await asyncio.sleep(interval)
            settled = await run_in_threadpool(wiring.retry_pending_writebacks)
            for item in settled:
                print(
                    "[写回待办] "
                    f"{item.bag_no} · {item.writeback_type} → {item.status} "
                    f"（已重试 {item.retry_count} 次"
                    + (f" · {item.last_error}" if item.last_error else "")
                    + "）",
                    file=sys.stdout,
                )
            _emit_sweep_summary(
                app,
                "巡检一轮（写回待办）",
                {
                    "failed": sum(
                        1 for item in settled if str(item.status) == "failed"
                    ),
                },
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - 巡检自身出错不拖垮服务
            print(f"[写回待办] 巡检本轮出错，已跳过：{exc}", file=sys.stderr)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m blood_audit.serve",
        description="临床用血审核闭环系统 · 常驻受理台",
    )
    parser.add_argument("--host", default="127.0.0.1", help="监听地址（默认仅本机）")
    parser.add_argument("--port", type=int, default=8080, help="监听端口（默认 8080）")
    parser.add_argument(
        "--log-level", default="info", help="uvicorn 日志级别（默认 info）"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """进程入口：先自检，再起服务。"""
    args = _build_parser().parse_args(argv)
    settings = load_settings()
    try:
        report = enforce_ready(settings)
    except ConfigError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    # 结构化日志：路径来自配置（环境变量），不在源码里写死。
    configure_logging(path=settings.log_path)
    logger = get_logger("serve")

    import uvicorn

    app = build_app(settings)
    _announce_startup(app, settings, report, logger)
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level)
    return 0


def _announce_startup(
    app: FastAPI,
    settings: Settings,
    report: Any,
    logger: Any,
) -> None:
    """启动时打印一份运行摘要（**能直接贴进工作群**）。

    启动那一刻是排障的高峰：信息科问「起来了没、连的哪条路、有没有降级」。
    这一段话把答案一次说完，不用再翻日志。
    """
    from .run_summary import RunSummary, collect_summary

    health = getattr(app.state, "channel_health", None)
    active = ""
    degraded = False
    if health is not None:
        snapshot = health.probe(settings)
        active = str(snapshot.get("active") or "")
        degraded = bool(health.degraded_channels())

    summary = collect_summary(
        app.state.store,
        batch="启动",
        elapsed_seconds=0.0,
        degraded=degraded,
        active_channel=active,
    )
    app.state.last_summary = summary
    logger.info(
        "serve.started",
        batch="启动",
        accepted=summary.accepted,
        closed=summary.closed,
        missed=summary.missed,
        alerts=summary.alerts,
        failed=summary.failed,
        degraded=summary.degraded,
        active_channel=summary.active_channel,
        mode=settings.start_mode,
        note=f"在途袋次 {app.state.store.chain_count()}",
    )
    # flush=True：服务是以非 TTY 跑的，stdout 是块缓冲——不显式冲刷，
    # 启动横幅会卡在缓冲区里，进程被停掉时连同横幅一起丢（排障时正好
    # 看不到「它起来没有、连的哪条路」）。
    print(summary.to_text(), file=sys.stdout, flush=True)
    print(f"受理台：{settings.console_base_url}", file=sys.stdout, flush=True)


if __name__ == "__main__":
    raise SystemExit(main())
