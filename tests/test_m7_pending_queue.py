"""M7 写回待办队列：失败写回进队列、指数退避重试、积压看得见。

**回写失败不能丢。** 这一层把「写回没成」从一句日志变成一笔**看得见的欠
账**，因此每条口径都要能被断言：

* **5xx / 超时 / 连不上** → 进队列，按**指数退避**重试；重试成功才销账；
* **4xx 字段校验失败** → **直接判失败**，同一份报文重发多少次都过不了对端
  校验，**不做无谓重试**（重试一条注定失败的报文，只会把对端日志刷爆）；
* **自动重试用尽** → **转人工处理队列**，不再自动重试（再自动重下去只是刷
  日志，而人工处理队列里有「该找谁、为什么失败、下一步做什么」）；
* **积压可见** → 队列深度与**最老待处理项的等待时长**进指标，受理台接口
  与底栏都看得见。

队列项自带**环节与科室**（入队那一刻记下的），不靠链状态反查——链可能已经
往前走，欠账却还挂着。

**落库**：受理台是常驻服务，重启一次就丢掉待办，等于把「写回失败」变成
「静默丢失」。所以队列落库，进程重启后欠账还在。
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from outbound_stub import StubServer, recorded_requests, reset_requests

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.ingest.normalize import normalize_chain
from blood_audit.metrics import (
    FAMILY_WRITEBACK_PENDING_DEPTH,
    FAMILY_WRITEBACK_PENDING_OLDEST_WAIT,
    MetricsCollector,
)
from blood_audit.outbound import Deliverer, HttpOutboundTransport
from blood_audit.routing import Dispatcher, default_registry, load_route_table
from blood_audit.stream.store import StreamStore
from blood_audit.wiring import WRITEBACK_TYPE_POST, ChainWiring
from blood_audit.writeback.queue import (
    PENDING_STATUS_FAILED,
    PENDING_STATUS_MANUAL,
    PENDING_STATUS_PENDING,
    PENDING_STATUS_WRITTEN,
    PendingWritebackQueue,
    RetryPolicy,
)

NOW = datetime(2026, 3, 1, 14, 0)

BASE_FIELDS: dict[str, object] = {
    "bag_no": "BT-2026-0801",
    "request_no": "BL-2026-0801",
    "requesting_dept": "普外科",
    "priority": "常规",
    "request_at": "2026-03-01 08:00",
    "consent_signed_at": "2026-03-01 08:20",
    "consent_signed_by": "S-0431",
    "indication_approved_at": "2026-03-01 08:40",
    "indication_approved_by": "S-0431",
    "crossmatch_result": "相合",
    "issued_at": "2026-03-01 09:10",
    "issued_by": "T-0001",
    "procedure_started_at": "2026-03-01 10:20",
    "procedure_ended_at": "2026-03-01 11:50",
    "post_management_at": "2026-03-01 13:05",
    "post_management_by": "N-0233",
}


def make_chain(**overrides):
    raw = dict(BASE_FIELDS)
    for key, value in overrides.items():
        if value is None:
            raw.pop(key, None)
        else:
            raw[key] = value
    return normalize_chain(raw, source_row=42, source_kind="bedside_delivery")


@pytest.fixture(scope="module")
def stub():
    with StubServer() as server:
        yield server


class _FlakyHandler(BaseHTTPRequestHandler):
    """前 N 次回 500，之后回 200 —— 对端「短暂故障后恢复」的最小替身。

    真实 socket、真实 HTTP：退避重试走的是 httpx 的真路径，不是内存里造
    一个假响应。
    """

    protocol_version = "HTTP/1.1"
    fail_times = 1
    seen: list[str] = []
    lock = threading.Lock()

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = raw.decode("utf-8", errors="replace") if raw else ""
        with self.lock:
            self.seen.append(body)
            failed = len(self.seen) <= self.fail_times
        if failed:
            status, payload = 500, {"error": "internal server error"}
        else:
            status, payload = 200, {"id": "EMR-REC-0001"}
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, fmt: str, *args: object) -> None:
        """别把访问日志刷到测试输出里。"""


class FlakyServer:
    """前 ``fail_times`` 次失败的本地替身。"""

    def __init__(self, fail_times: int = 1) -> None:
        handler = type(
            "_Handler",
            (_FlakyHandler,),
            {"fail_times": fail_times, "seen": [], "lock": threading.Lock()},
        )
        self._handler = handler
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(
            target=self._server.serve_forever, daemon=True, name="flaky-stub"
        )

    def __enter__(self) -> "FlakyServer":
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    @property
    def seen(self) -> list[str]:
        return list(self._handler.seen)


#: 测试用的退避口径：**抖动关掉**，间隔可精确断言（30 / 60 / 120 …）。
DETERMINISTIC_POLICY = RetryPolicy(
    base_seconds=30, cap_seconds=1800, max_retries=5, jitter_ratio=0.0
)


def make_wiring(
    stub: StubServer,
    *,
    emr_path: str = "",
    store: object | None = None,
    policy: RetryPolicy | None = None,
) -> ChainWiring:
    """接线层：写回地址指到替身服务器的指定路径上。"""
    registry = default_registry()
    return ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        store=store,
        emr_base_url=stub.base_url + emr_path,
        emr_token="test-token",
        sentinel_threshold=3,
        pending_queue=PendingWritebackQueue(
            policy=policy or DETERMINISTIC_POLICY, store=store
        ),
    )


def drive_to(chain, wiring: ChainWiring, target_seq: int, at: datetime = NOW) -> None:
    for seq in range(1, target_seq + 1):
        wiring.advance(chain, seq, at=at, subject="S-0431")


# ---------------------------------------------------------------------------
# 退避口径
# ---------------------------------------------------------------------------


def test_the_backoff_grows_by_a_power_of_two_and_stops_at_the_cap() -> None:
    """退避按 2 的幂次增长，封顶后不再涨。"""
    policy = RetryPolicy(base_seconds=30, cap_seconds=300, max_retries=8, jitter_ratio=0.0)

    delays = [policy.backoff_seconds(n) for n in range(1, 7)]

    assert delays == [30, 60, 120, 240, 300, 300]


def test_the_backoff_jitter_stays_inside_the_configured_band() -> None:
    """抖动在「基准」与「基准×(1+抖动)」之间，不越界。"""
    policy = RetryPolicy(base_seconds=100, cap_seconds=1000, max_retries=5, jitter_ratio=0.5)

    low = policy.backoff_seconds(1, rng=lambda: 0.0)
    high = policy.backoff_seconds(1, rng=lambda: 1.0)

    assert low == 100
    assert high == 150


def test_an_invalid_retry_policy_is_refused() -> None:
    """退避口径写错要当场报错，不静默用一个默认值。"""
    with pytest.raises(ValueError):
        RetryPolicy(base_seconds=0)
    with pytest.raises(ValueError):
        RetryPolicy(base_seconds=60, cap_seconds=30)
    with pytest.raises(ValueError):
        RetryPolicy(jitter_ratio=1.5)


# ---------------------------------------------------------------------------
# 5xx：进队列，按退避重试
# ---------------------------------------------------------------------------


def test_a_5xx_writeback_goes_into_the_queue_and_is_retried_with_backoff() -> None:
    """对端 5xx → 进待办队列；到点重试成功 → 销账，链可以闭环。"""
    with FlakyServer(fail_times=1) as flaky:
        wiring = make_wiring(flaky, emr_path="")
        chain = make_chain()

        drive_to(chain, wiring, 8)

        # 第一次写回真的发出去了，替身回了 500
        assert len(flaky.seen) == 1
        item = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
        assert item is not None
        assert item.status == PENDING_STATUS_PENDING
        assert item.retry_count == 0
        assert item.last_error == "E_OUTBOUND_SERVER_ERROR"
        assert item.next_retry_at == NOW + timedelta(seconds=30)
        # 欠账要看得见：欠了哪一袋、哪一环、哪个科室、为什么欠
        assert item.bag_no == chain.bag_no
        assert item.stage
        assert item.dept
        assert "500" in item.last_reason
        # 写回没成功 → 链不许进已闭环
        assert wiring.settle_closure(chain, at=NOW).allowed is False

        # 还没到重试时间：一条都不发
        wiring.retry_pending_writebacks(at=NOW + timedelta(seconds=10))
        assert len(flaky.seen) == 1

        # 到点了：重试（这一次对端正常）
        settled = wiring.retry_pending_writebacks(at=NOW + timedelta(seconds=31))

        assert len(flaky.seen) == 2
        assert len(settled) == 1
        assert settled[0].status == PENDING_STATUS_WRITTEN
        assert wiring.pending_queue.depth() == 0
        # 销账后闭环口径放开：已回写才算闭环
        assert wiring.settle_closure(chain, at=NOW).allowed is True


def test_the_retry_resends_the_same_payload_not_a_freshly_built_one() -> None:
    """重发的是**队列里存下的那一份报文**——同一份，不是重拼的。"""
    with FlakyServer(fail_times=1) as flaky:
        wiring = make_wiring(flaky, emr_path="")
        chain = make_chain()

        drive_to(chain, wiring, 8)
        first_body = flaky.seen[0]

        wiring.retry_pending_writebacks(at=NOW + timedelta(seconds=31))

        assert len(flaky.seen) == 2
        assert flaky.seen[1] == first_body


# ---------------------------------------------------------------------------
# 4xx：直接判失败，不做无谓重试
# ---------------------------------------------------------------------------


def test_a_4xx_writeback_is_judged_failed_and_never_retried(stub) -> None:
    """字段校验失败 → 直接判失败；**不重试**（同一报文重发没有意义）。"""
    reset_requests()
    wiring = make_wiring(stub, emr_path="/client-reject")
    chain = make_chain()

    drive_to(chain, wiring, 8)

    assert len(recorded_requests()) == 1
    item = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
    assert item is not None
    assert item.status == PENDING_STATUS_FAILED
    assert item.next_retry_at is None
    assert item.last_error == "E_OUTBOUND_REJECTED"
    assert item.last_disposition  # 明确给出处置动作，不是一句「失败了」

    # 再怎么等也不会自动重试
    wiring.retry_pending_writebacks(at=NOW + timedelta(days=1))

    assert len(recorded_requests()) == 1
    assert wiring.pending_queue.depth() == 0
    assert len(wiring.pending_queue.failed_items()) == 1
    # 链仍不许闭环：写回没成功
    assert wiring.settle_closure(chain, at=NOW).allowed is False


# ---------------------------------------------------------------------------
# 重试用尽：转人工处理队列
# ---------------------------------------------------------------------------


def test_exhausted_retries_move_to_the_manual_queue(stub) -> None:
    """自动重试用尽 → 转人工处理队列，不再自动重试。"""
    reset_requests()
    policy = RetryPolicy(base_seconds=1, cap_seconds=2, max_retries=3, jitter_ratio=0.0)
    wiring = make_wiring(stub, emr_path="/server-error", policy=policy)
    chain = make_chain()

    drive_to(chain, wiring, 8)
    assert len(recorded_requests()) == 1

    moment = NOW
    for _ in range(3):
        moment = moment + timedelta(seconds=5)
        wiring.retry_pending_writebacks(at=moment)

    item = wiring.pending_queue.get(chain.bag_no, WRITEBACK_TYPE_POST)
    assert item is not None
    assert item.status == PENDING_STATUS_MANUAL
    assert item.retry_count == 3
    assert item.manual_at is not None
    assert item.next_retry_at is None
    # 人工处理队列里有「该找谁、为什么失败、下一步做什么」
    assert item.last_error == "E_OUTBOUND_SERVER_ERROR"
    assert item.last_disposition

    # 之后不再自动重试
    before = len(recorded_requests())
    wiring.retry_pending_writebacks(at=moment + timedelta(days=1))
    assert len(recorded_requests()) == before
    assert len(wiring.pending_queue.manual_items()) == 1


# ---------------------------------------------------------------------------
# 积压可见：队列深度与最老等待时长进指标
# ---------------------------------------------------------------------------


def test_the_queue_depth_and_the_oldest_wait_reach_the_metrics(tmp_path) -> None:
    """积压进指标：深度与最老待处理项的等待时长各有样本。"""
    store = StreamStore(f"sqlite:///{tmp_path}/metrics.db")
    queue = PendingWritebackQueue(
        policy=DETERMINISTIC_POLICY,
        store=store,
        # 固定时钟：等待时长按 NOW 算，断言才稳定
        clock=lambda: NOW,
    )
    collector = MetricsCollector(store, pending_stats=queue.stats)

    class _Failure:
        code = "E_OUTBOUND_SERVER_ERROR"
        reason = "对端服务故障（500）"
        disposition = "稍后重试；连续失败转人工并保留请求体哈希供对账"
        retryable = True
        status_code = 500

    queue.enqueue(
        bag_no="BT-2026-0801",
        writeback_type=WRITEBACK_TYPE_POST,
        idempotency_key="BT-2026-0801:post-management",
        payload={"bag_no": "BT-2026-0801"},
        failure=_Failure(),
        stage="输血后管理",
        dept="普外科",
        at=NOW - timedelta(seconds=600),
    )
    queue.enqueue(
        bag_no="BT-2026-0802",
        writeback_type=WRITEBACK_TYPE_POST,
        idempotency_key="BT-2026-0802:post-management",
        payload={"bag_no": "BT-2026-0802"},
        failure=_Failure(),
        stage="输血后管理",
        dept="骨科",
        at=NOW - timedelta(seconds=60),
    )

    text = collector.render()

    assert FAMILY_WRITEBACK_PENDING_DEPTH in text
    assert FAMILY_WRITEBACK_PENDING_OLDEST_WAIT in text
    # 深度按（环节, 科室）分组：普外科 1 条、骨科 1 条
    assert 'blood_audit_writeback_pending_depth{dept="普外科",stage="输血后管理"} 1.0' in text
    assert 'blood_audit_writeback_pending_depth{dept="骨科",stage="输血后管理"} 1.0' in text
    # 最老等待时长：600 秒（那一笔欠得最久）
    assert (
        'blood_audit_writeback_pending_oldest_wait_seconds{dept="普外科",stage="输血后管理"} 600.0'
        in text
    )
    # 指标标签里不许出现袋号
    assert "BT-2026-0801" not in text


def test_the_backlog_is_visible_on_the_console_endpoint(tmp_path, stub) -> None:
    """受理台接口给出欠账台账：欠了多少、欠了多久、为什么欠。"""
    from fastapi.testclient import TestClient

    from blood_audit.serve import build_app

    reset_requests()
    store = StreamStore(f"sqlite:///{tmp_path}/console.db")
    wiring = make_wiring(stub, emr_path="/server-error", store=store)
    chain = make_chain()
    drive_to(chain, wiring, 8)

    app = build_app(store=store, wiring=wiring)
    with TestClient(app) as client:
        response = client.get("/api/writeback/pending")

    assert response.status_code == 200
    payload = response.json()
    assert payload["depth"] == 1
    assert payload["owed_depth"] == 1
    assert payload["oldest_wait_seconds"] >= 0
    assert payload["items"][0]["bag_no"] == chain.bag_no
    assert payload["items"][0]["last_error"] == "E_OUTBOUND_SERVER_ERROR"
    assert "E_WRITEBACK_QUEUED" in payload["error_codes"]


def test_the_console_status_bar_shows_the_writeback_backlog() -> None:
    """受理台底栏有一栏写回积压：欠了多少写回，欠了多久。"""
    from pathlib import Path

    html = Path("src/blood_audit/web/index.html").read_text(encoding="utf-8")
    assert "status-writeback" in html
    assert "写回积压" in html


# ---------------------------------------------------------------------------
# 落库：进程重启后欠账还在
# ---------------------------------------------------------------------------


def test_the_pending_queue_survives_a_restart(tmp_path) -> None:
    """受理台重启一次，待办不能跟着丢——否则「写回失败」变成「静默丢失」。"""
    store = StreamStore(f"sqlite:///{tmp_path}/restart.db")
    policy = RetryPolicy(base_seconds=30, cap_seconds=1800, max_retries=5, jitter_ratio=0.0)

    class _Failure:
        code = "E_OUTBOUND_TIMEOUT"
        reason = "出站超时"
        disposition = "先重试一次；连续超时转人工并查对端服务状态"
        retryable = True
        status_code = 0

    queue = PendingWritebackQueue(policy=policy, store=store, clock=lambda: NOW)
    queue.enqueue(
        bag_no="BT-2026-0901",
        writeback_type=WRITEBACK_TYPE_POST,
        idempotency_key="BT-2026-0901:post-management",
        payload={"bag_no": "BT-2026-0901", "request_no": "BL-2026-0901"},
        failure=_Failure(),
        stage="输血后管理",
        dept="普外科",
        at=NOW,
    )

    # 新进程：新的队列实例，读回落库的待办
    revived = PendingWritebackQueue(policy=policy, store=store, clock=lambda: NOW)
    loaded = revived.load_from_store()

    assert loaded == 1
    item = revived.get("BT-2026-0901", WRITEBACK_TYPE_POST)
    assert item is not None
    assert item.status == PENDING_STATUS_PENDING
    assert item.stage == "输血后管理"
    assert item.dept == "普外科"
    assert item.payload["request_no"] == "BL-2026-0901"
    assert item.last_error == "E_OUTBOUND_TIMEOUT"
