#!/usr/bin/env python3
"""告警出站的真机冒烟：真服务 + 真巡检 + 真 webhook。

为什么要有这个脚本：这一层的价值全在**真的发出去**——漏环判出来那一刻，院内
消息群里那条消息得真的到。设计稿与静态样张不算数，「代码里有 outbound 调用」
也不算数。

流程：
    1. 在本机起一个**真 socket** 的院内消息群替身（记录收到的报文）；另一条
       路径返回 404，模拟「机器人被移出群聊」；
    2. 起 uvicorn（FastAPI 应用就是线上的那个），把第一环时限压到 1 分钟、
       漏环巡检调到 2 秒；
    3. 用受理接口灌一条**脱敏样例**袋次（袋号 / 申请单号，无姓名与住院号）；
    4. 漏环巡检判出「用血申请超时」→ **告警真的发到院内消息群**（真 HTTP）；
    5. 核对替身收到的报文：袋号 / 环节 / 责任科室 / 超时时长 / 受理台链接，
       且**不含**患者标识；
    6. 查受理台的告警出站台账：发出 1 条、合并 0 条、失败 0 条；
    7. 再起一台服务，webhook 指到 404 那条路径 → 失败**看得见**（固定错误码 +
       处置动作），不是静默吞掉。

用法：
    python3 scripts/smoke_notify.py
退出码 0 表示告警出站在真服务上按口径跑通。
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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"

BAG_NO = "BT-2026-9401"
REQUEST_NO = "REQ-2026-9401"
DEPT = "普外科"

_RECEIVED: list[dict] = []


class _WebhookHandler(BaseHTTPRequestHandler):
    """院内消息群替身：``/hook`` 正常收，``/removed`` 回 404（机器人被踢）。"""

    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = raw.decode("utf-8", errors="replace")
        _RECEIVED.append({"path": self.path, "body": body})
        if "/removed" in self.path:
            status = 404
            payload = {"error": "invalid webhook url"}
        else:
            status = 200
            payload = {"errcode": 0, "errmsg": "ok"}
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
        return sock.getsockname()[1]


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


def _wait_for(base: str, path: str, predicate, timeout: float, label: str) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        status, body = _request(base + path)
        last = body if status == 200 else last
        if last and predicate(last):
            return last
        time.sleep(1.0)
    raise SystemExit(f"超时：{label} 未在 {timeout:.0f} 秒内出现（最后一次读到：{last}）")


def _smoke_stage_config() -> str:
    """从随包的环节配置派生一份冒烟用的：只把**第一环**的时限压到 1 分钟。"""
    text = (SRC / "blood_audit" / "chain" / "stages.yaml").read_text(encoding="utf-8")
    text = text.replace(
        'version: "stages-2026.12.03-1"', 'version: "stages-smoke-1min"', 1
    )
    text = text.replace("deadline_minutes: 30\n", "deadline_minutes: 1\n", 1)
    text = text.replace(
        "emergency_deadline_minutes: 10\n", "emergency_deadline_minutes: 1\n", 1
    )
    return text


def _run_service(
    *,
    port: int,
    workdir: Path,
    webhook: str,
    log_name: str,
    bag_no: str,
    request_no: str,
) -> subprocess.Popen:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC)
    env["BLOOD_START_MODE"] = "degraded"
    env["BLOOD_AUDIT_DB_URL"] = f"sqlite:///{workdir / 'smoke.db'}"
    env["BLOOD_STAGE_CONFIG"] = str(workdir / "stages.yaml")
    env["BLOOD_MISSED_SWEEP_SECONDS"] = "2"
    env["BLOOD_LEASE_SWEEP_SECONDS"] = "2"
    env["BLOOD_REF_SALT"] = "院内固定盐-2026"
    env["BLOOD_ADMISSION_CAPACITY"] = "50"
    env["WECOM_WEBHOOK"] = webhook
    env["BLOOD_CONSOLE_BASE_URL"] = f"http://127.0.0.1:{port}/console/"
    env["BLOOD_NOTIFY_LOG"] = str(workdir / "notify.log")
    env["BLOOD_NOTIFY_RATE_LIMIT_SECONDS"] = "60"

    log_path = Path(__file__).resolve().parent.parent.parent / "logs" / log_name
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, "-m", "blood_audit.serve", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
    )
    process._log_handle = handle  # type: ignore[attr-defined]
    return process


def _stop(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:  # pragma: no cover
        process.kill()
    handle = getattr(process, "_log_handle", None)
    if handle is not None:
        handle.close()


def main() -> int:
    hook_port = _free_port()
    hook = ThreadingHTTPServer(("127.0.0.1", hook_port), _WebhookHandler)
    hook.daemon_threads = True
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_base = f"http://127.0.0.1:{hook_port}"

    workdir = Path(tempfile.mkdtemp(prefix="blood-notify-smoke-"))
    (workdir / "stages.yaml").write_text(_smoke_stage_config(), encoding="utf-8")
    port = _free_port()
    base = f"http://127.0.0.1:{port}"

    print(f"[0] 院内消息群替身已起：{hook_base}（/hook 正常，/removed 回 404）")
    process = _run_service(
        port=port,
        workdir=workdir,
        webhook=f"{hook_base}/hook",
        log_name="task34-notify-smoke.log",
        bag_no=BAG_NO,
        request_no=REQUEST_NO,
    )
    try:
        if not _wait_healthy(base):
            raise SystemExit("服务没起来（见日志）")
        print(f"[1] 服务已就绪：{base}")

        status, receipt = _request(
            base + "/api/requests",
            {
                "bag_no": BAG_NO,
                "request_no": REQUEST_NO,
                "requesting_dept": DEPT,
                "patient_ref": "0123-53810f5a",
                "priority": "常规",
            },
        )
        assert status == 201, (status, receipt)
        print(f"[2] 受理袋次 {receipt['bag_no']} → 环节 {receipt.get('stage')}")

        ledger = _wait_for(
            base,
            "/api/notifications",
            lambda body: body.get("total", 0) >= 1,
            timeout=150.0,
            label="告警出站记录",
        )
        record = ledger["records"][0]
        assert record["status"] == "sent", record
        assert record["delivered"] is True, record
        assert record["bag_no"] == BAG_NO, record
        print(f"[3] 漏环巡检判出漏环 → 告警已送达院内消息群（{record['channel_id']}）")

        # 替身真的收到了这条告警（真 HTTP，不是构造出来的记录）
        sent = [item for item in _RECEIVED if "/hook" in item["path"]]
        assert sent, "院内消息群替身没有收到任何告警"
        content = json.loads(sent[-1]["body"])["text"]["content"]
        assert BAG_NO in content, content
        assert "用血申请" in content, content
        assert DEPT in content, content
        assert "已超时" in content or "已到时限" in content, content
        assert f"bag_no={BAG_NO}" in content, content
        # 告警正文里**没有**患者标识
        for banned in ("patient_ref", "0123-53810f5a", "住院号", "姓名"):
            assert banned not in content, content
        print("[4] 替身收到的报文核对通过：袋号 / 环节 / 责任科室 / 超时时长 / 受理台链接")

        status, ledger = _request(base + "/api/notifications")
        assert status == 200, ledger
        assert ledger["sent"] == 1, ledger
        assert ledger["failed"] == 0, ledger
        assert ledger["merged"] == 0, ledger
        print("[5] 告警出站台账：发出 1 条、合并 0 条、失败 0 条")
    finally:
        _stop(process)

    # ---- 第二轮：webhook 指到 404 那条路径 → 失败必须看得见 --------------
    print("[6] 第二轮：webhook 指向 /removed（模拟机器人被移出群聊）")
    workdir2 = Path(tempfile.mkdtemp(prefix="blood-notify-smoke2-"))
    (workdir2 / "stages.yaml").write_text(_smoke_stage_config(), encoding="utf-8")
    port2 = _free_port()
    base2 = f"http://127.0.0.1:{port2}"
    process2 = _run_service(
        port=port2,
        workdir=workdir2,
        webhook=f"{hook_base}/removed",
        log_name="task34-notify-smoke-fail.log",
        bag_no="BT-2026-9402",
        request_no="REQ-2026-9402",
    )
    try:
        if not _wait_healthy(base2):
            raise SystemExit("第二轮服务没起来（见日志）")
        status, receipt = _request(
            base2 + "/api/requests",
            {
                "bag_no": "BT-2026-9402",
                "request_no": "REQ-2026-9402",
                "requesting_dept": DEPT,
                "patient_ref": "0123-53810f5a",
                "priority": "常规",
            },
        )
        assert status == 201, (status, receipt)

        ledger = _wait_for(
            base2,
            "/api/notifications",
            lambda body: body.get("failed", 0) >= 1,
            timeout=150.0,
            label="告警失败记录",
        )
        record = ledger["records"][0]
        assert record["status"] == "failed", record
        assert record["delivered"] is False, record
        assert record["code"] == "E_OUTBOUND_CHANNEL_REMOVED", record
        assert "机器人" in record["disposition"], record
        print(f"[7] 失败看得见：{record['code']} · {record['disposition']}")

        # 失败也写进了结构化日志（不写日志等于失败不可见）
        log_lines = [
            line
            for line in (workdir2 / "notify.log").read_text(encoding="utf-8").splitlines()
            if line
        ]
        assert log_lines, "失败必须写日志"
        logged = json.loads(log_lines[-1])
        assert logged["event"] == "notify.failed", logged
        assert logged["code"] == "E_OUTBOUND_CHANNEL_REMOVED", logged
        print("[8] 失败已写进结构化日志（notify.failed）")
    finally:
        _stop(process2)
        hook.shutdown()
        hook.server_close()

    print("告警出站真机冒烟通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
