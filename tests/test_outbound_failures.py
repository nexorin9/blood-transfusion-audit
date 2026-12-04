"""M7 出站失败路径统一套件：六类失败各有固定码、人读的失败原因与处置动作。

出站失败有七种**处置方式完全不同**的形状：

======================  ==========================================
超时                    重试；连续超时转人工并查对端状态
连不上                  核对地址与网络；确认服务在跑再重试
5xx                     稍后重试；连续失败转人工并留请求体哈希
4xx 字段校验失败         改报文；同一报文重试没有意义
幂等键重复              按已写回处理；核对目标记录 id
限频（429）              退避后重发；同一告警按时间窗合并
机器人被移除            人工把机器人拉回群并更新 webhook
======================  ==========================================

本套件用**真实 socket 的本地替身**跑这些路径（httpx 真实往返），断言三件事：

* 分类正确、**错误码固定**（码不随文案变，历史失败记录才对得上账）；
* **失败原因**说清是哪一次、哪一类；**处置动作**说清下一步谁做什么；
* 该不该重试、该不该阻断闭环，判据明确（幂等重复按「已写回」处理，不阻断）。
"""

from __future__ import annotations

import pytest
from outbound_stub import StubServer, recorded_requests, reset_requests

from blood_audit.outbound import (
    CHANNEL_EMR,
    CHANNEL_WECOM,
    OUTBOUND_ERROR_CODES,
    Deliverer,
    DeliveryOutcome,
    FailureKind,
    HttpOutboundTransport,
    OutboundRequest,
    classify,
    error_code_table,
)


@pytest.fixture(scope="module")
def stub():
    with StubServer() as server:
        yield server


@pytest.fixture(scope="module")
def deliverer():
    return Deliverer(HttpOutboundTransport())


def _request(
    base: str,
    marker: str = "",
    *,
    channel: str = CHANNEL_EMR,
    timeout: float = 5.0,
    key: str = "BT-2026-0401:输后管理",
) -> OutboundRequest:
    return OutboundRequest(
        channel=channel,
        url=f"{base}{marker}",
        method="POST",
        headers={"Content-Type": "application/json"},
        body={"bag_no": "BT-2026-0401", "writeback_type": "输后管理"},
        idempotency_key=key,
        timeout_seconds=timeout,
    )


def _assert_readable(outcome: DeliveryOutcome) -> None:
    """失败原因与处置动作必须是人能直接念出来、直接照着做的话。"""
    reason = outcome.reason
    disposition = outcome.disposition
    assert reason, "失败原因不能为空"
    assert disposition, "处置动作不能为空"
    assert any("一" <= ch <= "鿿" for ch in reason), "失败原因要用中文写清楚"
    assert any("一" <= ch <= "鿿" for ch in disposition), "处置动作要用中文写清楚"
    actionable = ("重试", "核对", "联系", "补齐", "人工", "拉进群", "更新", "确认")
    assert any(word in disposition for word in actionable), (
        f"处置动作要说清下一步谁做什么，实得：{disposition}"
    )


# ---------------------------------------------------------------------------
# 六类失败路径
# ---------------------------------------------------------------------------


def test_timeout_is_classified_and_readable(deliverer, stub) -> None:
    """超时：可重试，阻断闭环。"""
    outcome = deliverer.deliver(_request(stub.base_url, "/timeout", timeout=0.3))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.TIMEOUT
    assert outcome.failure.code == "E_OUTBOUND_TIMEOUT"
    assert outcome.failure.retryable is True
    assert outcome.blocks_closure is True
    assert "超时" in outcome.reason
    _assert_readable(outcome)


def test_server_error_is_classified_and_readable(deliverer, stub) -> None:
    """5xx：可重试（退避重试由 pending_writeback 队列做），阻断闭环。"""
    outcome = deliverer.deliver(_request(stub.base_url, "/server-error"))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.SERVER_ERROR
    assert outcome.failure.code == "E_OUTBOUND_SERVER_ERROR"
    assert outcome.failure.retryable is True
    assert outcome.blocks_closure is True
    _assert_readable(outcome)


def test_client_reject_is_not_retried(deliverer, stub) -> None:
    """4xx 字段校验失败：重试没有意义，不重试，阻断闭环。"""
    outcome = deliverer.deliver(_request(stub.base_url, "/client-reject"))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.CLIENT_REJECT
    assert outcome.failure.code == "E_OUTBOUND_REJECTED"
    assert outcome.failure.retryable is False
    assert outcome.blocks_closure is True
    # 失败原因要把对端说了什么带回来（现场要照着改报文）
    assert "bag_no" in outcome.reason
    _assert_readable(outcome)


def test_duplicate_idempotency_key_counts_as_written(deliverer, stub) -> None:
    """幂等键重复：记录已经在对端了 —— 按**已写回**处理，不阻断闭环。"""
    outcome = deliverer.deliver(_request(stub.base_url, "/duplicate"))
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.DUPLICATE
    assert outcome.failure.code == "E_OUTBOUND_DUPLICATE"
    assert outcome.failure.retryable is False
    assert outcome.written is True
    assert outcome.blocks_closure is False
    _assert_readable(outcome)


def test_webhook_rate_limit_is_classified_and_readable(deliverer, stub) -> None:
    """webhook 限频：可重试（退避），阻断闭环。"""
    outcome = deliverer.deliver(
        _request(stub.base_url, "/rate-limited", channel=CHANNEL_WECOM)
    )
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.RATE_LIMITED
    assert outcome.failure.code == "E_OUTBOUND_RATE_LIMITED"
    assert outcome.failure.retryable is True
    assert outcome.blocks_closure is True
    assert "限频" in outcome.reason
    _assert_readable(outcome)


def test_removed_bot_is_classified_and_readable(deliverer, stub) -> None:
    """机器人被移出群聊：不能重试（重试一百次也没用），要人工拉回群。"""
    outcome = deliverer.deliver(
        _request(stub.base_url, "/channel-removed", channel=CHANNEL_WECOM)
    )
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.CHANNEL_REMOVED
    assert outcome.failure.code == "E_OUTBOUND_CHANNEL_REMOVED"
    assert outcome.failure.retryable is False
    assert outcome.blocks_closure is True
    assert "机器人" in outcome.reason
    _assert_readable(outcome)


def test_unreachable_is_classified_and_readable(deliverer) -> None:
    """连不上：地址不通 / 服务没起。

    用一个**解析不出来**的主机（``.invalid`` 保留域，RFC 2606 保证不解析）
    ——连不上必须是确定的，不能靠「找一个没人监听的端口」赌运气。
    """
    outcome = deliverer.deliver(
        _request("http://emr.invalid", timeout=5.0)
    )
    assert outcome.ok is False
    assert outcome.failure is not None
    assert outcome.failure.kind is FailureKind.UNREACHABLE
    assert outcome.failure.code == "E_OUTBOUND_UNREACHABLE"
    assert outcome.failure.retryable is True
    assert outcome.blocks_closure is True
    _assert_readable(outcome)


# ---------------------------------------------------------------------------
# 成功路径与账目
# ---------------------------------------------------------------------------


def test_success_carries_the_target_record_id(deliverer, stub) -> None:
    """写回成功：把对端返回的记录 id 落下来（对账要靠它）。"""
    outcome = deliverer.deliver(_request(stub.base_url))
    assert outcome.ok is True
    assert outcome.written is True
    assert outcome.blocks_closure is False
    assert outcome.target_resource_id == "EMR-REC-0001"
    assert outcome.disposition == "无需处置"


def test_every_failure_kind_has_a_fixed_code_with_meaning_and_action() -> None:
    """七类失败都在错误码表里登记，码、含义、处置动作三样都不缺。"""
    table = {row["code"] for row in error_code_table()}
    expected_codes = {
        "E_OUTBOUND_TIMEOUT",
        "E_OUTBOUND_UNREACHABLE",
        "E_OUTBOUND_SERVER_ERROR",
        "E_OUTBOUND_REJECTED",
        "E_OUTBOUND_DUPLICATE",
        "E_OUTBOUND_RATE_LIMITED",
        "E_OUTBOUND_CHANNEL_REMOVED",
        "E_OUTBOUND_NOT_CONFIGURED",
    }
    assert expected_codes <= table
    for code, item in OUTBOUND_ERROR_CODES.items():
        assert item["含义"].strip(), f"{code} 缺含义"
        assert item["处置"].strip(), f"{code} 缺处置建议"


def test_same_status_means_different_things_on_different_channels() -> None:
    """同一个 404：在 webhook 上是机器人被移除，在 EMR 上是写回地址不对。"""
    webhook = classify(404, "not found", channel=CHANNEL_WECOM)
    emr = classify(404, "not found", channel=CHANNEL_EMR)
    assert webhook.kind is FailureKind.CHANNEL_REMOVED
    assert emr.kind is FailureKind.CLIENT_REJECT


def test_bot_removed_is_recognised_from_the_body_even_on_200_like_rejects() -> None:
    """有的网关回 400 但正文直说「webhook 无效」——按正文认，不只看状态码。"""
    report = classify(400, "invalid webhook url", channel=CHANNEL_WECOM)
    assert report.kind is FailureKind.CHANNEL_REMOVED
    assert report.code == "E_OUTBOUND_CHANNEL_REMOVED"


def test_delivery_actually_reaches_the_peer(deliverer, stub) -> None:
    """确认这些路径走的是**真实 socket**，不是内存里的假响应。"""
    reset_requests()
    deliverer.deliver(_request(stub.base_url, "/server-error"))
    assert len(recorded_requests()) == 1
    assert "/server-error" in recorded_requests()[0]["path"]
