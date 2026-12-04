#!/usr/bin/env python3
"""真机冒烟：回写一致性对账（``python -m blood_audit.cli reconcile``）。

跑的是**发布出去的命令**，不是内部函数：

1. 起一个本地 EMR 替身（**真实 socket、真实 HTTP**）——它同时扮演两个角色：
   收写回（POST）与回读记录（GET）。
2. 用真接线层把一条袋次从用血申请一路推到已闭环：写回是真发出去的
   （替身收到报文并存下记录），链状态与事件链真落进 SQLite。
3. 把替身里那条记录删掉——模拟「对端那条记录没了」。
4. **以子进程方式**跑 ``python -m blood_audit.cli reconcile``，只给环境变量
   （``BLOOD_AUDIT_DB_URL`` / ``EMR_BASE_URL`` / ``EMR_API_TOKEN``），看它
   报什么、退出码是几、清单落没落盘。

用法::

    python3 scripts/smoke_reconcile.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from blood_audit.chain import ChainMachine, load_stage_config  # noqa: E402
from blood_audit.ingest.normalize import normalize_chain  # noqa: E402
from blood_audit.outbound import Deliverer, HttpOutboundTransport  # noqa: E402
from blood_audit.routing import Dispatcher, default_registry, load_route_table  # noqa: E402
from blood_audit.stream.store import StreamStore  # noqa: E402
from blood_audit.wiring import ChainWiring  # noqa: E402

NOW = datetime(2026, 3, 1, 14, 0)

FIELDS: dict[str, Any] = {
    "bag_no": "BT-2026-SMOKE1",
    "request_no": "BL-2026-SMOKE1",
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


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        stub = self.server.stub
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (json.JSONDecodeError, UnicodeDecodeError):
            payload = {}
        stub.posted.append(payload)
        stub.counter += 1
        bag_no = str(payload.get("bag_no") or "")
        stub.records.setdefault(bag_no, []).append(
            {"id": f"EMR-REC-{stub.counter:04d}", **payload}
        )
        self._respond(201, {"id": f"EMR-REC-{stub.counter:04d}"})

    def do_GET(self) -> None:  # noqa: N802
        stub = self.server.stub
        params = parse_qs(urlparse(self.path).query)
        bag_no = (params.get("bag_no") or [""])[0]
        self._respond(200, {"records": stub.records.get(bag_no, [])})

    def _respond(self, status: int, payload: Any) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args: Any) -> None:
        """别把替身服务器的访问日志刷到输出里。"""


class Stub:
    def __init__(self) -> None:
        self.records: dict[str, list[dict[str, Any]]] = {}
        self.posted: list[dict[str, Any]] = []
        self.counter = 0
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server.daemon_threads = True
        self._server.stub = self  # type: ignore[attr-defined]

    def __enter__(self) -> "Stub":
        import threading

        threading.Thread(
            target=self._server.serve_forever, daemon=True, name="emr-stub"
        ).start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._server.shutdown()
        self._server.server_close()

    @property
    def base_url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        db_url = f"sqlite:///{tmp_dir / 'smoke.db'}"
        reports_dir = tmp_dir / "reports"

        with Stub() as stub:
            store = StreamStore(db_url)
            registry = default_registry()
            wiring = ChainWiring(
                machine=ChainMachine(load_stage_config()),
                dispatcher=Dispatcher(registry, load_route_table()),
                registry=registry,
                deliverer=Deliverer(HttpOutboundTransport()),
                store=store,
                emr_base_url=stub.base_url,
                emr_token="smoke-token",
            )
            chain = normalize_chain(dict(FIELDS), source_row=42, source_kind="bedside_delivery")
            for seq in range(1, 10):
                wiring.advance(chain, seq, at=NOW, subject="S-0431")

            print(f"[1] 链已推到第 {chain.stages[-1].seq} 环，状态 {chain.state.value}")
            print(f"    写回报文真发出去 {len(stub.posted)} 份，对端存下 {len(stub.records)} 袋")
            if chain.state.value != "已闭环":
                print("    !! 链没进已闭环，对账无从谈起")
                return 1

            # 模拟「对端那条记录没了」
            stub.records.clear()
            print("[2] 把替身里那条记录删掉，模拟对端记录丢失")

            env = dict(os.environ)
            env["PYTHONPATH"] = str(ROOT / "src")
            env["BLOOD_AUDIT_DB_URL"] = db_url
            env["EMR_BASE_URL"] = stub.base_url
            env["EMR_API_TOKEN"] = "smoke-token"
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "blood_audit.cli",
                    "reconcile",
                    "--reports-dir",
                    str(reports_dir),
                ],
                capture_output=True,
                text=True,
                env=env,
                cwd=str(ROOT),
                timeout=120,
            )
            print("[3] reconcile 退出码 =", proc.returncode)
            print(proc.stdout.rstrip())
            if proc.stderr.strip():
                print("stderr:", proc.stderr.rstrip())

            ledgers = list(reports_dir.glob("reconcile-*.csv"))
            if not ledgers:
                print("    !! 没有落盘对账清单")
                return 1
            content = ledgers[0].read_text(encoding="utf-8-sig")
            print(f"[4] 对账清单：{ledgers[0].name}")
            for line in content.splitlines():
                print("   ", line)

            if proc.returncode != 1:
                print("    !! 有差异时退出码应为 1")
                return 1
            if "chain_closed_no_record" not in content:
                print("    !! 清单里没有「链已闭环但 EMR 无记录」这一类")
                return 1
            if "replay_writeback" not in content:
                print("    !! 清单里没有给出「重放写回」的建议动作")
                return 1

            # 通道不可达：报「通道不可达」，不报「记录丢失」
            print("[5] 把 EMR 地址指向一个没人监听的端口，再跑一次")
            env["EMR_BASE_URL"] = "http://127.0.0.1:9"
            proc2 = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "blood_audit.cli",
                    "reconcile",
                    "--reports-dir",
                    str(reports_dir),
                ],
                capture_output=True,
                text=True,
                env=env,
                cwd=str(ROOT),
                timeout=120,
            )
            print("    退出码 =", proc2.returncode)
            print("   ", proc2.stderr.strip().replace("\n", "\n    "))
            if proc2.returncode != 2:
                print("    !! 通道不可用时退出码应为 2")
                return 1
            if "回读失败不等于对端没有记录" not in proc2.stderr:
                print("    !! 没有说清「回读失败不等于对端没有记录」")
                return 1

            print("[6] 冒烟通过：差异清单分类正确、建议动作到位、通道故障不误报丢失")

            # 清单给的建议动作得真能按下去：另起一条链单独验一遍重放闭环。
            replay_code = _replay_roundtrip(
                tmp_dir, f"sqlite:///{tmp_dir / 'smoke-replay.db'}"
            )
            if replay_code != 0:
                return replay_code
        return 0


def _replay_roundtrip(tmp_dir: Path, db_url: str) -> int:
    """清单给的「重放写回」得真能按下去：补回去之后差异应当消失。

    这一段单独跑一遍完整链路：推链 → 写回成功 → 删掉对端那条记录 →
    对账报出差异 → **人工重放**补回去 → 再对账，差异应当没了。
    """
    reports_dir = tmp_dir / "reports-replay"
    with Stub() as stub:
        store = StreamStore(db_url)
        registry = default_registry()
        wiring = ChainWiring(
            machine=ChainMachine(load_stage_config()),
            dispatcher=Dispatcher(registry, load_route_table()),
            registry=registry,
            deliverer=Deliverer(HttpOutboundTransport()),
            store=store,
            emr_base_url=stub.base_url,
            emr_token="smoke-token",
        )
        chain = normalize_chain(
            dict(FIELDS), source_row=42, source_kind="bedside_delivery"
        )
        for seq in range(1, 10):
            wiring.advance(chain, seq, at=NOW, subject="S-0431")
        stub.records.clear()

        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT / "src")
        env["BLOOD_AUDIT_DB_URL"] = db_url
        env["EMR_BASE_URL"] = stub.base_url
        env["EMR_API_TOKEN"] = "smoke-token"

        print("[A] 按清单的建议动作人工重放：writeback-replay")
        replay = subprocess.run(
            [
                sys.executable,
                "-m",
                "blood_audit.cli",
                "writeback-replay",
                "--bag-no",
                chain.bag_no,
                "--by",
                "T-0009",
                "--reason",
                "病历里那条记录没了，按清单补回去",
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(ROOT),
            timeout=120,
        )
        print("    退出码 =", replay.returncode)
        print("   ", replay.stdout.strip().replace("\n", "\n    "))
        if replay.stderr.strip():
            print("    stderr:", replay.stderr.strip().replace("\n", "\n    "))
        if replay.returncode != 0:
            print("    !! 人工重放应当成功")
            return 1
        if not stub.records.get(chain.bag_no):
            print("    !! 对端没有真的收下补回去的记录")
            return 1

        print("[B] 再对一次账，这一条差异应当消失")
        again = subprocess.run(
            [
                sys.executable,
                "-m",
                "blood_audit.cli",
                "reconcile",
                "--reports-dir",
                str(reports_dir),
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(ROOT),
            timeout=120,
        )
        print("    退出码 =", again.returncode)
        print("   ", again.stdout.strip().replace("\n", "\n    "))
        if again.returncode != 0:
            print("    !! 补回去之后不该再有差异")
            return 1
    print("[C] 人工重放闭环：对账报出的差异能被真的修掉")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
