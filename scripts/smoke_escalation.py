#!/usr/bin/env python3
"""三级升级链的真机冒烟：真服务 + 真巡检 + 真接口。

为什么要有这个脚本：升级链这一层的价值全在**流转**——漏环判出来当场开单、
超时未响应自动升下一级、接收方响应后关闭。这三件事在单测里是几个函数调用，
在真服务里是**两个常驻巡检线程**（漏环巡检 + 升级巡检）跑出来的结果。设计稿与
静态样张不算数。

流程：
    1. 在临时目录建库与两份短时限配置（1 分钟的环节时限、1 分钟的响应时限）；
    2. 起 uvicorn（FastAPI 应用就是线上的那个），巡检间隔调到 2 秒；
    3. 用受理接口灌一条**脱敏样例**袋次（袋号 / 申请单号，无姓名与住院号）；
    4. 漏环巡检判出「用血申请超时」→ **开升级单**（第 1 级 护士长）；
    5. 升级巡检发现超时未响应 → **自动升到第 2 级**（输血科）；
    6. POST 响应 → 升级关闭；
    7. 逐项断言并打印结论。

用法：
    python3 scripts/smoke_escalation.py
退出码 0 表示升级链在真服务上按口径流转。
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"

BAG_NO = "BT-2026-9301"
REQUEST_NO = "REQ-2026-9301"
DEPT = "普外科"

STAGE_CONFIG = """\
version: "stages-smoke-1min"
effective_from: "2026-01-01"
basis: "冒烟用：把第一环的时限压到 1 分钟"
baseline_version: "stages-baseline-2018-08"
removed_stages: []
stages:
  - seq: 1
    stage: 用血申请
    state: 申请
    role: 临床医师
    dept_from: request_dept
    dept: ""
    deadline_minutes: 1
    emergency_deadline_minutes: 1
    required: true
    allow_skip: false
    confirmation_point: ""
    missing_consequence: 用血申请未进链
    basis: "国卫医发〔2018〕8号 十七（二）2 · 用血申请"
    origin: institutional
    basis_status: confirmed
    depends_on: []
    time_field: request_at
"""


def _smoke_stage_config() -> str:
    """从随包的环节配置派生一份冒烟用的：只把**第一环**的时限压到 1 分钟。

    环节清单不能少——少一个必审环节而没有理由，配置装载当场拒收（这是第 25
    条任务立下的纪律）。所以这里改时限，不改环节。
    """
    text = (SRC / "blood_audit" / "chain" / "stages.yaml").read_text(encoding="utf-8")
    text = text.replace(
        'version: "stages-2026.12.03-1"', 'version: "stages-smoke-1min"', 1
    )
    text = text.replace("deadline_minutes: 30\n", "deadline_minutes: 1\n", 1)
    text = text.replace("emergency_deadline_minutes: 10\n", "emergency_deadline_minutes: 1\n", 1)
    return text

ESCALATION_CONFIG = """\
version: "escalation-smoke-1min"
levels:
  - level: 1
    label: 护士长
    dept: ""
    role: 护士长
    response_minutes: 1
  - level: 2
    label: 输血科
    dept: 输血科
    role: 配血岗
    response_minutes: 60
  - level: 3
    label: 医务科
    dept: 医务科
    role: 医务科
    response_minutes: 60
"""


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


def _wait_for(base: str, predicate, timeout: float, label: str) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        status, body = _request(base + "/api/escalations")
        last = body if status == 200 else last
        if last and predicate(last):
            return last
        time.sleep(2.0)
    raise SystemExit(f"超时：{label} 未在 {timeout:.0f} 秒内出现（最后一次读到：{last}）")


def main() -> int:
    workdir = Path(tempfile.mkdtemp(prefix="blood-escalation-smoke-"))
    (workdir / "stages.yaml").write_text(_smoke_stage_config(), encoding="utf-8")
    (workdir / "escalation.yaml").write_text(ESCALATION_CONFIG, encoding="utf-8")
    port = _free_port()
    base = f"http://127.0.0.1:{port}"

    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC)
    env["BLOOD_START_MODE"] = "degraded"
    env["BLOOD_AUDIT_DB_URL"] = f"sqlite:///{workdir / 'smoke.db'}"
    env["BLOOD_STAGE_CONFIG"] = str(workdir / "stages.yaml")
    env["BLOOD_ESCALATION_CONFIG"] = str(workdir / "escalation.yaml")
    env["BLOOD_MISSED_SWEEP_SECONDS"] = "2"
    env["BLOOD_ESCALATION_SWEEP_SECONDS"] = "2"
    env["BLOOD_LEASE_SWEEP_SECONDS"] = "2"
    env["BLOOD_REF_SALT"] = "院内固定盐-2026"
    env["BLOOD_ADMISSION_CAPACITY"] = "50"

    log_path = Path(__file__).resolve().parent.parent.parent / "logs" / "task33-serve-smoke.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, "-m", "blood_audit.serve", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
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
            lambda body: body.get("total", 0) >= 1,
            timeout=150.0,
            label="漏环判出后的升级单",
        )
        case = ledger["cases"][0]
        assert case["current_level"] == 1, case
        assert case["dept"] == DEPT, case
        # 漏环详情随升级请求一起走：环节 / 责任科室 / 已超时时长 / 时限依据
        assert case["missed"]["stage"] == "用血申请", case
        assert case["missed"]["dept"] == DEPT, case
        assert case["missed"]["deadline_minutes"] == 1, case
        assert case["missed"]["config_version"] == "stages-smoke-1min", case
        assert case["missed"]["overdue_seconds"] >= 0, case
        first = case["records"][0]
        assert first["label"] == "护士长", first
        assert first["to_dept"] == DEPT, first
        assert first["status"] == "open", first
        print(
            f"[3] 漏环巡检判出漏环 → 已开升级单 {case['escalation_id']}"
            f"（第 {case['current_level']} 级 {first['label']} · 接收 {first['to_dept']}）"
            f" 超时 {case['missed']['overdue_seconds']} 秒"
        )

        ledger = _wait_for(
            base,
            lambda body: any(
                item.get("current_level") == 2 for item in body.get("cases", [])
            ),
            timeout=150.0,
            label="超时自动升级到第 2 级",
        )
        case = ledger["cases"][0]
        assert case["current_level"] == 2, case
        latest = case["records"][-1]
        assert latest["to_dept"] == "输血科", latest
        assert latest["to_staff"].startswith("SX-"), latest
        statuses = [record["status"] for record in case["records"]]
        assert statuses == ["open", "timeout", "open"], statuses
        print(f"[4] 升级巡检：超时未响应 → 自动升到第 2 级 {latest['label']}（{latest['to_dept']}）")

        status, body = _request(
            base + f"/api/escalations/{case['escalation_id']}/respond",
            {
                "responder": "SX-1001",
                "response": "已通知床旁补录输血记录",
                "dept": "输血科",
            },
        )
        assert status == 200, (status, body)
        assert body["action"] == "responded", body
        print(f"[5] 接收方响应 → 升级关闭（响应人 {body['record']['responder']}）")

        status, ledger = _request(base + "/api/escalations")
        assert status == 200, ledger
        assert ledger["closed"] == 1 and ledger["open"] == 0, ledger
        closed = ledger["cases"][0]
        assert closed["status"] == "closed", closed
        assert closed["closed_by"] == "SX-1001", closed
        print("[6] 升级台账：在开 0 条、已关 1 条 —— 闭环成立")
        return 0
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            process.kill()
        handle.close()


if __name__ == "__main__":
    raise SystemExit(main())
