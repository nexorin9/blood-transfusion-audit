#!/usr/bin/env python3
"""写回待办队列的真机冒烟：真服务 + 真退避重试 + 真指标。

为什么要有这个脚本：这一层的价值全在**欠账不丢**——写回失败之后，这条链还
欠着一次写回，而这件事必须**在真服务上**看得见（接口、指标），并且**真的
会被重发出去**。设计稿与静态样张不算数，「代码里有 outbound 调用」也不算
数。

流程：
    1. 在本机起一个**真 socket** 的 EMR 替身（第一次回 500 = 对端故障，
       之后回 200 = 对端恢复）；
    2. 用产品自己的代码走一遍真实的写回失败路径：造一条走到输后管理的袋
       链 → 真的发一次写回 → 对端回 500 → **进待办队列**（带重试次数、下次
       重试时间与最后一次错误）→ 落库；
    3. 起 uvicorn（FastAPI 应用就是线上的那个），读回落库的待办；
    4. 查 ``GET /api/writeback/pending``：欠了几笔、欠了多久、为什么欠；
    5. 查 ``GET /metrics``：队列深度与最老待处理项的等待时长两族样本在；
    6. 退避压到 1 秒、巡检压到 2 秒 → 巡检**真的把那一笔重发出去**，替身收
       到报文 → 欠账销掉（深度归零）；
    7. 核对替身收到的报文：带幂等键、**不含**患者标识。

用法：
    python3 scripts/smoke_pending_queue.py
退出码 0 表示写回待办队列在真服务上按口径跑通。
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
sys.path.insert(0, str(SRC))

BAG_NO = "BT-2026-9501"
REQUEST_NO = "REQ-2026-9501"
DEPT = "普外科"

_RECEIVED: list[dict] = []

#: 一条能走到输后管理的袋链（脱敏样例：只有袋号与申请单号，无姓名住院号）
BASE_FIELDS: dict[str, object] = {
    "bag_no": BAG_NO,
    "request_no": REQUEST_NO,
    "requesting_dept": DEPT,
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


class _EmrHandler(BaseHTTPRequestHandler):
    """EMR 替身：第一次回 500（对端故障），之后回 200（对端恢复）。"""

    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = raw.decode("utf-8", errors="replace")
        _RECEIVED.append(
            {
                "path": self.path,
                "body": body,
                "idempotency_key": self.headers.get("Idempotency-Key") or "",
            }
        )
        if len(_RECEIVED) == 1:
            status, payload = 500, {"error": "internal server error"}
        else:
            status, payload = 200, {"id": "EMR-REC-0951"}
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args: object) -> None:
        """别把替身服务器的访问日志刷到测试输出里。"""


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _request(url: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None
    method = "GET"
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        method = "POST"
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            body = response.read().decode("utf-8")
            return response.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}


def _request_text(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return response.status, response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8")


def _wait_healthy(base: str, timeout: float = 30.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as response:
                if response.status == 200:
                    return True
        except (urllib.error.URLError, OSError):
            time.sleep(0.2)
    return False


def main() -> int:
    emr_port = _free_port()
    app_port = _free_port()
    emr_url = f"http://127.0.0.1:{emr_port}"
    base = f"http://127.0.0.1:{app_port}"

    server = ThreadingHTTPServer(("127.0.0.1", emr_port), _EmrHandler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    workdir = tempfile.mkdtemp(prefix="pending-queue-smoke-")
    db_path = Path(workdir) / "blood_audit.db"
    db_url = f"sqlite:///{db_path}"
    log_path = Path(workdir) / "serve.log"

    # --- 第一步：走一遍真实的写回失败路径 --------------------------------
    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.ingest.normalize import normalize_chain
    from blood_audit.outbound import Deliverer, HttpOutboundTransport
    from blood_audit.stream.store import StreamStore
    from blood_audit.writeback.emr import EmrWritebackClient, WRITEBACK_TYPE_POST
    from blood_audit.writeback.queue import PendingWritebackQueue, RetryPolicy

    store = StreamStore(db_url)
    client = EmrWritebackClient.from_env(
        Deliverer(HttpOutboundTransport()),
        env={"EMR_BASE_URL": emr_url, "EMR_API_TOKEN": "smoke-token"},
    )
    queue = PendingWritebackQueue(
        policy=RetryPolicy(
            base_seconds=1, cap_seconds=4, max_retries=5, jitter_ratio=0.0
        ),
        store=store,
    )

    # 造一条走到输后管理的袋链（与三种取数形态归一后的结构一致）
    chain = normalize_chain(dict(BASE_FIELDS), source_row=42, source_kind="bedside_delivery")
    machine = ChainMachine(load_stage_config())
    machine.start(chain, at=datetime.now(), subject="S-0431")
    for seq in range(2, 9):
        machine.advance(chain, seq, at=datetime.now(), subject="S-0431")

    # 真的发一次写回：替身第一次回 500
    result = client.write_or_report(chain, WRITEBACK_TYPE_POST, at=datetime.now())
    if result.outcome.ok:
        raise SystemExit("替身本该回 500，却回了成功——冒烟前提不成立")
    failure = result.outcome.failure
    if failure is None:
        raise SystemExit("写回失败却没有失败结论——冒烟前提不成立")

    item = queue.enqueue(
        bag_no=chain.bag_no,
        writeback_type=WRITEBACK_TYPE_POST,
        idempotency_key=result.idempotency_key,
        payload=result.payload,
        failure=failure,
        request_body_hash=result.request_body_hash,
        stage="输血后管理",
        dept=DEPT,
        at=datetime.now(),
    )
    print(f"[待办] 写回失败已进队列：{item.bag_no} · {item.last_error}")
    print(f"[待办] 下次重试时间：{item.next_retry_at}")

    # --- 第二步：起真服务 -------------------------------------------------
    env = dict(os.environ)
    env.update(
        {
            "BLOOD_START_MODE": "degraded",
            "BLOOD_AUDIT_DB_URL": db_url,
            "EMR_BASE_URL": emr_url,
            "EMR_API_TOKEN": "smoke-token",
            "BLOOD_WRITEBACK_RETRY_BASE_SECONDS": "1",
            "BLOOD_WRITEBACK_RETRY_CAP_SECONDS": "4",
            "BLOOD_WRITEBACK_MAX_RETRIES": "5",
            "BLOOD_WRITEBACK_RETRY_SWEEP_SECONDS": "2",
            "PYTHONPATH": str(SRC),
        }
    )
    process = subprocess.Popen(
        [sys.executable, "-m", "blood_audit.serve", "--port", str(app_port)],
        cwd=str(ROOT),
        env=env,
        stdout=open(log_path, "w", encoding="utf-8"),
        stderr=subprocess.STDOUT,
    )
    try:
        if not _wait_healthy(base):
            raise SystemExit(f"服务没起来：见 {log_path}")
        print(f"[服务] 已就绪：{base}")

        status, body = _request(base + "/api/writeback/pending")
        if status != 200:
            raise SystemExit(f"待办接口返回 {status}：{body}")
        depth = body.get("depth")
        owed = body.get("owed_depth")
        first = (body.get("items") or [{}])[0]
        print(
            f"[待办] 接口读回：深度={depth} 欠账={owed} "
            f"最久等待={body.get('oldest_wait_seconds')} 秒 "
            f"错误码={first.get('last_error')} 环节={first.get('stage')} 科室={first.get('dept')}"
        )
        if depth != 1 or owed != 1:
            raise SystemExit("重启后欠账没读回来——待办丢了")

        status, text = _request_text(base + "/metrics")
        if status != 200:
            raise SystemExit(f"指标接口返回 {status}")
        for family in (
            "blood_audit_writeback_pending_depth",
            "blood_audit_writeback_pending_oldest_wait_seconds",
        ):
            if family not in text:
                raise SystemExit(f"指标里没有 {family}")
            print(f"[指标] {family} 在")

        # --- 第三步：等巡检把那一笔真的重发出去 --------------------------
        deadline = time.time() + 40
        while time.time() < deadline:
            status, body = _request(base + "/api/writeback/pending")
            if status == 200 and body.get("depth") == 0:
                break
            time.sleep(1.0)
        else:
            raise SystemExit("巡检没把欠账重发出去（深度没归零）")

        print(f"[待办] 巡检重发后深度归零；替身收到 {len(_RECEIVED)} 次请求")
        if len(_RECEIVED) < 2:
            raise SystemExit("替身没收到重发的那一次")
        last = _RECEIVED[-1]
        if not last["idempotency_key"]:
            raise SystemExit("重发没带幂等键")
        if BAG_NO not in last["body"]:
            raise SystemExit("重发报文里没有袋号")
        for forbidden in ("住院号", "admission_no", "patient_ref", "姓名"):
            if forbidden in last["body"]:
                raise SystemExit(f"重发报文里出现了患者标识：{forbidden}")
        print(f"[待办] 重发报文带幂等键 {last['idempotency_key']}，无患者标识")
        return 0
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover - 兜底
            process.kill()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    raise SystemExit(main())
