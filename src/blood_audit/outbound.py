"""出站通用层：传输、失败分类与投递结论。

出站有三条路——写回电子病历（④EMR）、发院内消息告警（webhook）、拉院内接口
（①FHIR）。三条路**失败的方式不一样，处置方式也不一样**：超时可以重试，5xx
可以重试，4xx 字段校验失败重试多少次都没用，幂等键重复说明记录已经在那里了，
限频要退避，机器人被移出群聊要人工重新拉群。

所以本模块只做三件事，**不碰业务语义**：

1. **传输**：真的把请求发出去（httpx），超时可配，凭据由调用方从环境变量读
   后放进请求头——本模块里一个凭据字面量都不留；
2. **失败分类**：把「返回了什么」归成固定的七类，每类带**固定错误码**、
   **人读的失败原因**与**处置动作**（码不随文案变，前端、导出物、运行摘要
   引用同一张表）；
3. **投递结论**：一次出站只有两种结果——**送达**或**失败并带处置动作**。
   幂等键重复算「已送达」（记录已经在那里了），这条口径直接影响
   「已回写才算闭环」。

重试与退避**不在本层**：那是 pending_writeback 队列的活（指数退避 + 上限 +
转人工）。本层只回答「这一次成没成、为什么、该怎么办」。
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Mapping, Protocol

__all__ = [
    "CHANNEL_EMR",
    "CHANNEL_WECOM",
    "OUTBOUND_ERROR_CODES",
    "Deliverer",
    "DeliveryOutcome",
    "FailureKind",
    "FailureReport",
    "HttpOutboundTransport",
    "OutboundError",
    "OutboundRequest",
    "OutboundResponse",
    "OutboundTransport",
    "classify",
    "classify_exception",
    "error_code_table",
    "not_configured_failure",
]


#: 出站通道名。分类时按通道区分——同一个 404，在 webhook 上是「机器人被移除」，
#: 在 EMR 上是「写回地址不对」，处置动作完全不同。
CHANNEL_EMR = "emr"
CHANNEL_WECOM = "wecom"


class FailureKind(str, Enum):
    """出站失败的七类。**分类是穷尽的**：出站失败要么落进其中一类，要么是
    本层没见过的形状（归到 :attr:`CLIENT_REJECT`，不许悄悄放过）。"""

    #: 超过时限没回（连接超时、读超时、网关超时）
    TIMEOUT = "timeout"
    #: 压根连不上（地址不对、服务没起、网络不通）
    UNREACHABLE = "unreachable"
    #: 对端 5xx（服务端故障）
    SERVER_ERROR = "server_error"
    #: 4xx 字段校验失败：请求本身不合法，重试没有意义
    CLIENT_REJECT = "client_reject"
    #: 幂等键重复：同一个键的记录已经在对端了
    DUPLICATE = "duplicate"
    #: 被限频（429）：请求太快，等一会儿再发
    RATE_LIMITED = "rate_limited"
    #: 机器人被移出群聊（webhook 通道专有）
    CHANNEL_REMOVED = "channel_removed"


#: 出站固定错误码表：码 → 含义 + 处置动作。
#:
#: **码不随文案变**：前端标色、导出物汇总、运行摘要与失败路径回归套件都引用
#: 这一张表；改了文案不改码，改了码历史失败记录就对不上账了。
OUTBOUND_ERROR_CODES: dict[str, dict[str, str]] = {
    "E_OUTBOUND_TIMEOUT": {
        "含义": "出站超时（连接或读取超时）",
        "处置": "先重试一次；连续超时转人工并查对端服务状态",
    },
    "E_OUTBOUND_UNREACHABLE": {
        "含义": "出站连不上（地址不通、服务未起或网络不通）",
        "处置": "核对地址与院内网络策略；确认服务在跑再重试",
    },
    "E_OUTBOUND_SERVER_ERROR": {
        "含义": "对端返回 5xx（服务端故障）",
        "处置": "稍后重试；连续失败转人工并保留请求体哈希供对账",
    },
    "E_OUTBOUND_REJECTED": {
        "含义": "对端返回 4xx（字段校验失败，请求本身不合法）",
        "处置": "按错误里的字段名改报文；同一报文重试没有意义",
    },
    "E_OUTBOUND_DUPLICATE": {
        "含义": "幂等键重复，对端已存在同键记录",
        "处置": "按已写回处理；核对目标记录 id 后再决定是否补写",
    },
    "E_OUTBOUND_RATE_LIMITED": {
        "含义": "被限频（429），请求过快",
        "处置": "退避后重发；同一告警按时间窗合并，不要连发；连续限频转人工查通道",
    },
    "E_OUTBOUND_CHANNEL_REMOVED": {
        "含义": "院内消息机器人已被移出群聊",
        "处置": "请信息科把机器人重新拉进群并更新 WECOM_WEBHOOK",
    },
    "E_OUTBOUND_NOT_CONFIGURED": {
        "含义": "出站地址或凭据未配置",
        "处置": "按启动自检的提示补齐环境变量后重启",
    },
    "E_OUTBOUND_UNKNOWN": {
        "含义": "出站失败但没能归到具体分类（失败报告本身缺失）",
        "处置": "查同一批次的结构化日志里的失败原文；补齐失败报告后重发，"
        "不要把这类失败当成成功",
    },
}


def error_code_table() -> list[dict[str, str]]:
    """错误码表（导出物与 README 的「错误与降级」表共用同一份）。"""
    return [
        {"code": code, "含义": item["含义"], "处置": item["处置"]}
        for code, item in OUTBOUND_ERROR_CODES.items()
    ]


@dataclass(frozen=True)
class FailureReport:
    """一次出站失败的结论。

    四个必填位：**码**（固定）、**失败原因**（人读，说清是哪一次、哪一类）、
    **处置动作**（人读，说清下一步谁做什么）、**能不能重试**。
    """

    kind: FailureKind
    code: str
    reason: str
    disposition: str
    retryable: bool = False
    #: 这一类失败是否**阻断闭环**。回写没成功就不许置已闭环（口径见 spec.md
    #: 「已回写 EMR 才算闭环」），所以除幂等重复外都阻断。
    blocks_closure: bool = True
    status_code: int = 0
    channel: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "code": self.code,
            "reason": self.reason,
            "disposition": self.disposition,
            "retryable": self.retryable,
            "blocks_closure": self.blocks_closure,
            "status_code": self.status_code,
            "channel": self.channel,
        }


def _body_text(body: str | bytes | None) -> str:
    if body is None:
        return ""
    if isinstance(body, bytes):
        try:
            return body.decode("utf-8", errors="replace")
        except Exception:  # pragma: no cover - 解码兜底
            return ""
    return body


def _mentions_bot_removed(body: str) -> bool:
    """对端报文里是否明说「机器人没了」。

    webhook 通道的 404/410 基本都是这一类；但有的网关会回 400 带一句
    "invalid webhook url" 或 "bot not found"——这类**不看状态码也要认出来**，
    否则现场看到的只是一句「请求被拒」。
    """
    lowered = body.lower()
    markers = (
        "invalid webhook",
        "bot not found",
        "robot not found",
        "webhook is invalid",
        "机器人",
        "已移除",
        "not in the chat",
    )
    return any(marker in lowered for marker in markers)


def classify(
    status_code: int,
    body: str | bytes | None = "",
    *,
    channel: str = CHANNEL_EMR,
) -> FailureReport:
    """把一次 HTTP 返回归到固定的失败分类里。

    参数
    ----
    status_code:
        对端返回的状态码。
    body:
        对端返回的正文（用来识别「机器人被移除」这类带说明的拒绝）。
    channel:
        出站通道名（``emr`` / ``wecom``）。同一个状态码在不同通道上含义不同。

    返回的 :class:`FailureReport` 带固定错误码、人读的失败原因与处置动作。
    """
    text = _body_text(body)
    snippet = text.strip().replace("\n", " ")[:120]

    if status_code == 429:
        return FailureReport(
            kind=FailureKind.RATE_LIMITED,
            code="E_OUTBOUND_RATE_LIMITED",
            reason=(
                f"被限频（429）：请求过快，对端让等一会儿再发"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_RATE_LIMITED"]["处置"],
            retryable=True,
            blocks_closure=True,
            status_code=status_code,
            channel=channel,
        )

    if channel == CHANNEL_WECOM and (
        status_code in (404, 410) or _mentions_bot_removed(text)
    ):
        return FailureReport(
            kind=FailureKind.CHANNEL_REMOVED,
            code="E_OUTBOUND_CHANNEL_REMOVED",
            reason=(
                f"院内消息机器人已被移出群聊（{status_code}）"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_CHANNEL_REMOVED"]["处置"],
            retryable=False,
            blocks_closure=True,
            status_code=status_code,
            channel=channel,
        )

    if status_code == 409:
        return FailureReport(
            kind=FailureKind.DUPLICATE,
            code="E_OUTBOUND_DUPLICATE",
            reason=(
                "幂等键重复（409）：对端已存在同一幂等键的记录，本次不重复写"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_DUPLICATE"]["处置"],
            retryable=False,
            # 记录已经在那里了 —— 按「已写回」处理，不阻断闭环
            blocks_closure=False,
            status_code=status_code,
            channel=channel,
        )

    if status_code in (408, 504):
        return FailureReport(
            kind=FailureKind.TIMEOUT,
            code="E_OUTBOUND_TIMEOUT",
            reason=(
                f"对端等待超时（{status_code}）"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_TIMEOUT"]["处置"],
            retryable=True,
            blocks_closure=True,
            status_code=status_code,
            channel=channel,
        )

    if status_code >= 500:
        return FailureReport(
            kind=FailureKind.SERVER_ERROR,
            code="E_OUTBOUND_SERVER_ERROR",
            reason=(
                f"对端服务故障（{status_code}）"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_SERVER_ERROR"]["处置"],
            retryable=True,
            blocks_closure=True,
            status_code=status_code,
            channel=channel,
        )

    if 400 <= status_code < 500:
        return FailureReport(
            kind=FailureKind.CLIENT_REJECT,
            code="E_OUTBOUND_REJECTED",
            reason=(
                f"对端拒绝请求（{status_code}），多半是字段校验没过"
                + (f"；返回内容：{snippet}" if snippet else "")
            ),
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_REJECTED"]["处置"],
            retryable=False,
            blocks_closure=True,
            status_code=status_code,
            channel=channel,
        )

    # 没见过的形状：归到「被拒」，不许悄悄放过
    return FailureReport(
        kind=FailureKind.CLIENT_REJECT,
        code="E_OUTBOUND_REJECTED",
        reason=f"对端返回了预期外的状态码 {status_code}",
        disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_REJECTED"]["处置"],
        retryable=False,
        blocks_closure=True,
        status_code=status_code,
        channel=channel,
    )


def classify_exception(exc: BaseException, *, channel: str = CHANNEL_EMR) -> FailureReport:
    """把传输层异常归到固定的失败分类里。

    **超时与连不上是两件事**：超时是「对端没在时限内回话」，连不上是「压根
    没连上」。处置动作不一样，所以分类也不一样。
    """
    name = type(exc).__name__
    text = str(exc)
    if "Timeout" in name:
        return FailureReport(
            kind=FailureKind.TIMEOUT,
            code="E_OUTBOUND_TIMEOUT",
            reason=f"出站超时：{name}: {text}" if text else f"出站超时：{name}",
            disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_TIMEOUT"]["处置"],
            retryable=True,
            blocks_closure=True,
            channel=channel,
        )
    return FailureReport(
        kind=FailureKind.UNREACHABLE,
        code="E_OUTBOUND_UNREACHABLE",
        reason=f"出站连不上：{name}: {text}" if text else f"出站连不上：{name}",
        disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_UNREACHABLE"]["处置"],
        retryable=True,
        blocks_closure=True,
        channel=channel,
    )


# ---------------------------------------------------------------------------
# 请求 / 响应
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OutboundRequest:
    """一次出站请求。

    **凭据由调用方从环境变量读出来后放进 ``headers``**——本模块不读环境变量，
    也不认识哪个头是凭据，只负责把头原样发出去。
    """

    channel: str
    url: str
    method: str = "POST"
    headers: dict[str, str] = field(default_factory=dict)
    body: dict[str, Any] | None = None
    idempotency_key: str = ""
    timeout_seconds: float = 10.0
    request_id: str = ""

    def __post_init__(self) -> None:
        if not self.request_id:
            object.__setattr__(self, "request_id", f"out-{uuid.uuid4().hex[:12]}")

    def to_dict(self) -> dict[str, Any]:
        """可追溯视图：**不带凭据头**（Authorization 一律掩掉）。"""
        headers = {
            key: ("***" if key.lower() in {"authorization", "x-api-key"} else value)
            for key, value in self.headers.items()
        }
        return {
            "request_id": self.request_id,
            "channel": self.channel,
            "method": self.method,
            "url": self.url,
            "headers": headers,
            "idempotency_key": self.idempotency_key,
            "timeout_seconds": self.timeout_seconds,
            "body": self.body,
        }


@dataclass(frozen=True)
class OutboundResponse:
    """一次出站响应。"""

    status_code: int
    body: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    elapsed_ms: float = 0.0

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    def json(self) -> Any:
        """尽量把正文解析成 JSON；解析不了就原样返回文本。"""
        try:
            return json.loads(self.body)
        except (json.JSONDecodeError, TypeError):
            return self.body


class OutboundError(RuntimeError):
    """传输层失败：压根没拿到 HTTP 响应（超时、连不上）。

    拿到响应但状态码不对的情况**不抛异常**——那是 :func:`classify` 的活，
    抛异常会让「对端回了什么」这条信息在异常链里丢掉。
    """

    def __init__(self, message: str, *, failure: FailureReport) -> None:
        self.failure = failure
        super().__init__(message)


class OutboundTransport(Protocol):
    """传输口。生产用 httpx，测试用本地替身。"""

    def send(self, request: OutboundRequest) -> OutboundResponse:
        ...


class HttpOutboundTransport:
    """真的把请求发出去（httpx）。

    只做一件事：把 :class:`OutboundRequest` 变成一次真实的 HTTP 调用。
    **超时按请求给**，不设模块级默认——院内 EMR 与院内消息的超时要求不一样。
    """

    def __init__(self, client: Any | None = None) -> None:
        self._client = client
        self._owns_client = client is None

    def _ensure_client(self) -> Any:
        if self._client is None:
            import httpx

            # trust_env=False：**院内系统不走外网代理**。环境里配了
            # HTTP_PROXY 的话，出站报文会被绕出医院网络——EMR 写回与院内消息
            # 都不该走这条路；代理还会把「连不上」变成一个对端的 502，现场
            # 看不出到底是网络不通还是对方挂了。
            self._client = httpx.Client(follow_redirects=False, trust_env=False)
        return self._client

    def send(self, request: OutboundRequest) -> OutboundResponse:
        import time

        import httpx

        client = self._ensure_client()
        started = time.monotonic()
        try:
            response = client.request(
                request.method,
                request.url,
                headers=dict(request.headers),
                json=request.body,
                timeout=request.timeout_seconds,
            )
        except httpx.TimeoutException as exc:
            raise OutboundError(
                f"出站超时：{request.channel} {request.url}",
                failure=classify_exception(exc, channel=request.channel),
            ) from exc
        except httpx.HTTPError as exc:
            raise OutboundError(
                f"出站失败：{request.channel} {request.url}",
                failure=classify_exception(exc, channel=request.channel),
            ) from exc
        elapsed = (time.monotonic() - started) * 1000
        return OutboundResponse(
            status_code=response.status_code,
            body=response.text,
            headers={key: value for key, value in response.headers.items()},
            elapsed_ms=elapsed,
        )

    def close(self) -> None:
        if self._client is not None and self._owns_client:
            self._client.close()
            self._client = None


# ---------------------------------------------------------------------------
# 投递结论
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DeliveryOutcome:
    """一次出站的结论。

    ``ok`` 是「这次成功了吗」；``written`` 是「东西是不是已经在对端了」——
    幂等键重复时 ``ok`` 为 False 但 ``written`` 为 True（记录本来就在那里）。
    「已回写才算闭环」用的是 :attr:`written`，不是 :attr:`ok`。
    """

    channel: str
    idempotency_key: str = ""
    ok: bool = False
    status_code: int = 0
    body: str = ""
    failure: FailureReport | None = None
    request_id: str = ""
    elapsed_ms: float = 0.0
    target_resource_id: str = ""

    @property
    def written(self) -> bool:
        """东西是否已经在对端。幂等重复也算。"""
        if self.ok:
            return True
        if self.failure is not None and self.failure.kind is FailureKind.DUPLICATE:
            return True
        return False

    @property
    def reason(self) -> str:
        """人读的失败原因（成功时给一句「已送达」）。"""
        if self.failure is not None:
            return self.failure.reason
        return f"已送达（{self.status_code}）"

    @property
    def disposition(self) -> str:
        """人读的处置动作（成功时给「无需处置」）。"""
        if self.failure is not None:
            return self.failure.disposition
        return "无需处置"

    @property
    def blocks_closure(self) -> bool:
        """这一类失败是否阻断闭环。"""
        if self.failure is None:
            return False
        return self.failure.blocks_closure

    def to_dict(self) -> dict[str, Any]:
        return {
            "channel": self.channel,
            "idempotency_key": self.idempotency_key,
            "ok": self.ok,
            "written": self.written,
            "status_code": self.status_code,
            "reason": self.reason,
            "disposition": self.disposition,
            "blocks_closure": self.blocks_closure,
            "request_id": self.request_id,
            "elapsed_ms": self.elapsed_ms,
            "target_resource_id": self.target_resource_id,
            "failure": self.failure.to_dict() if self.failure else None,
        }


class Deliverer:
    """出站投递口：所有出站都从这里走。

    有了它，「一次出站失败长什么样」只有**一种**说法——前端标色、导出物
    汇总、运行摘要与失败路径回归套件都读同一张
    :data:`OUTBOUND_ERROR_CODES` 表，不会各写各的。
    """

    def __init__(self, transport: OutboundTransport) -> None:
        self._transport = transport

    @property
    def transport(self) -> OutboundTransport:
        return self._transport

    def deliver(self, request: OutboundRequest) -> DeliveryOutcome:
        """发一次，并给出结论。**不重试**——重试是队列的活。"""
        try:
            response = self._transport.send(request)
        except OutboundError as exc:
            return DeliveryOutcome(
                channel=request.channel,
                idempotency_key=request.idempotency_key,
                ok=False,
                status_code=0,
                body="",
                failure=exc.failure,
                request_id=request.request_id,
            )

        if response.ok:
            return DeliveryOutcome(
                channel=request.channel,
                idempotency_key=request.idempotency_key,
                ok=True,
                status_code=response.status_code,
                body=response.body,
                request_id=request.request_id,
                elapsed_ms=response.elapsed_ms,
                target_resource_id=_extract_resource_id(response),
            )

        failure = classify(
            response.status_code, response.body, channel=request.channel
        )
        return DeliveryOutcome(
            channel=request.channel,
            idempotency_key=request.idempotency_key,
            ok=False,
            status_code=response.status_code,
            body=response.body,
            failure=failure,
            request_id=request.request_id,
            elapsed_ms=response.elapsed_ms,
            target_resource_id=_extract_resource_id(response),
        )


def _extract_resource_id(response: OutboundResponse) -> str:
    """从响应里取回写目标记录 id（对端给什么就存什么，取不到就空）。"""
    payload = response.json()
    if isinstance(payload, Mapping):
        for key in ("id", "resource_id", "record_id", "target_resource_id"):
            value = payload.get(key)
            if value:
                return str(value)
    return ""


def resource_id_of(response: OutboundResponse) -> str:
    """:func:`_extract_resource_id` 的公开别名（对账与导出物要用）。"""
    return _extract_resource_id(response)


def utcnow() -> datetime:
    """出站层的默认时钟（可被测试替换）。"""
    return datetime.now()


def not_configured_failure(channel: str) -> FailureReport:
    """出站地址或凭据缺失时的失败结论（**不静默跳过**）。

    **写回地址没配 ≠ 写回成功**——这条链还欠一次写回，链因此进不了已闭环，
    审核岗在总览上看得见它。没配就当配了，才是真正的静默丢数据。
    """
    return FailureReport(
        kind=FailureKind.CLIENT_REJECT,
        code="E_OUTBOUND_NOT_CONFIGURED",
        reason=f"{channel} 出站地址或凭据未配置，写回没有发出去",
        disposition=OUTBOUND_ERROR_CODES["E_OUTBOUND_NOT_CONFIGURED"]["处置"],
        retryable=False,
        blocks_closure=True,
        channel=channel,
    )
