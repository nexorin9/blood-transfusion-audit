#!/usr/bin/env python3
"""真机冒烟：《临床用血审核记录》导出（``python -m blood_audit.cli export``）。

跑的是**发布出去的那条命令**，不是内部函数：

1. 用真接线层把一条袋次从用血申请一路推到已闭环——链状态与事件链真落进
   SQLite（不是造出来的假数据）。
2. **以子进程方式**跑 ``python -m blood_audit.cli export --db-url …``，看它
   报什么、退出码是几、底稿落没落盘。
3. 打开底稿逐项核对：主表每袋一行、明细表每袋九行、九个环节的**业务时刻**
   是记录里的时刻（不是导出时刻）、来源坐标指回原始行、超链接真能点。
4. 扫一遍文件字节：患者姓名与住院号不能出现。

用法::

    python3 scripts/smoke_export.py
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

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from blood_audit.chain import ChainMachine, load_stage_config  # noqa: E402
from blood_audit.ingest.normalize import normalize_chain  # noqa: E402
from blood_audit.outbound import Deliverer, HttpOutboundTransport  # noqa: E402
from blood_audit.routing import Dispatcher, default_registry, load_route_table  # noqa: E402
from blood_audit.stream.store import StreamStore  # noqa: E402
from blood_audit.wiring import ChainWiring  # noqa: E402

NOW = datetime(2026, 3, 1, 14, 0)

#: 样本患者标识。导出物里不能出现这两个原值。
PATIENT_NAME = "欧阳明"
ADMISSION_NO = "ZY202601000123"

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
    "住院号": ADMISSION_NO,
    "患者姓名": PATIENT_NAME,
}


class _EmrHandler(BaseHTTPRequestHandler):
    """EMR 替身：收写回（真实 socket、真实 HTTP）。"""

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
        data = json.dumps(
            {"id": f"EMR-REC-{stub.counter:04d}"}, ensure_ascii=False
        ).encode("utf-8")
        self.send_response(201)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args: Any) -> None:
        """别把替身服务器的访问日志刷到输出里。"""


class _EmrStub:
    def __init__(self) -> None:
        self.posted: list[dict[str, Any]] = []
        self.counter = 0
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _EmrHandler)
        self._server.daemon_threads = True
        self._server.stub = self  # type: ignore[attr-defined]

    def __enter__(self) -> "_EmrStub":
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


def _sheet(path: Path, title: str):
    import openpyxl

    workbook = openpyxl.load_workbook(path)
    worksheet = workbook[title]
    headers = [cell.value for cell in worksheet[1]]
    rows = [
        {headers[index]: cell.value for index, cell in enumerate(row)}
        for row in worksheet.iter_rows(min_row=2)
    ]
    return headers, rows, worksheet


def main() -> int:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        db_url = f"sqlite:///{tmp_dir / 'smoke.db'}"
        out_path = tmp_dir / "临床用血审核记录.xlsx"

        store = StreamStore(db_url)
        registry = default_registry()
        with _EmrStub() as emr:
            wiring = ChainWiring(
                machine=ChainMachine(load_stage_config()),
                dispatcher=Dispatcher(registry, load_route_table()),
                registry=registry,
                deliverer=Deliverer(HttpOutboundTransport()),
                store=store,
                emr_base_url=emr.base_url,
                emr_token="smoke-token",
            )
            chain = normalize_chain(
                dict(FIELDS), source_row=42, source_kind="bedside_delivery"
            )
            for seq in range(1, 10):
                wiring.advance(chain, seq, at=NOW, subject="S-0431")
            print(f"[1] 链已推到第 {chain.stages[-1].seq} 环，状态 {chain.state.value}")
            print(f"    写回真发出去 {len(emr.posted)} 份（对端收到了）")
            if chain.state.value != "已闭环":
                print("    !! 链没进已闭环，底稿不成立")
                return 1

        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT / "src")
        env["BLOOD_AUDIT_DB_URL"] = db_url
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "blood_audit.cli",
                "export",
                "--db-url",
                db_url,
                "--out",
                str(out_path),
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=str(ROOT),
            timeout=120,
        )
        print("[2] export 退出码 =", proc.returncode)
        print(proc.stdout.rstrip())
        if proc.stderr.strip():
            print("stderr:", proc.stderr.rstrip())
        if proc.returncode != 0:
            print("    !! export 没跑通")
            return 1
        if not out_path.exists():
            print("    !! 底稿没落盘")
            return 1

        import openpyxl

        workbook = openpyxl.load_workbook(out_path)
        print("[3] 底稿里的表：", workbook.sheetnames)
        if workbook.sheetnames != ["临床用血审核记录", "环节明细", "判定与依据"]:
            print("    !! 三张表不齐")
            return 1

        headers, rows, worksheet = _sheet(out_path, "临床用血审核记录")
        if len(rows) != 1:
            print(f"    !! 主表行数应为 1，实得 {len(rows)}")
            return 1
        main_row = rows[0]
        print(f"    主表：袋号 {main_row['袋号']}｜科室 {main_row['申请科室']}｜"
              f"闭环 {main_row['闭环状态']}｜系统判定 {main_row['系统判定'] or '（无异常）'}")
        if main_row["闭环状态"] != "已闭环":
            print("    !! 主表闭环状态不对")
            return 1

        _d_headers, detail_rows, detail_sheet = _sheet(out_path, "环节明细")
        print(f"[4] 环节明细 {len(detail_rows)} 行")
        if len(detail_rows) != 9:
            print("    !! 明细表每袋应九行")
            return 1
        for row in detail_rows:
            print(
                f"    第 {row['环节序号']} 环 {row['环节名']}："
                f"{row['开始时间']} → {row['结束时间']}｜时限 {row['时限(分钟)']} 分钟"
                f"｜超时 {row['是否超时']}｜责任 {row['责任科室']}·{row['责任人工号'] or '（未定）'}"
            )

        transfusion = next(
            row for row in detail_rows if row["环节序号"] == 6
        )
        if not str(transfusion["开始时间"]).startswith("2026-03-01 10:20"):
            print(f"    !! 环节起止写的是导出时刻而不是记录里的业务时刻："
                  f"{transfusion['开始时间']}")
            return 1
        if str(transfusion["时长(分钟)"]) != "90":
            print(f"    !! 输血时长应为 90 分钟，实得 {transfusion['时长(分钟)']}")
            return 1

        source_label = str(detail_rows[0]["来源坐标"] or "")
        print(f"[5] 来源坐标：{source_label}")
        if "第 42 行" not in source_label:
            print("    !! 来源坐标没有指回原始行")
            return 1

        bag_column = [cell.value for cell in worksheet[1]].index("袋号") + 1
        link = worksheet.cell(row=2, column=bag_column).hyperlink
        target = (link.target or link.location or "") if link else ""
        print(f"[6] 主表袋号超链接 → {target}")
        if "环节明细" not in target:
            print("    !! 主表袋号点不回环节明细")
            return 1

        blob = out_path.read_bytes()
        for secret in (PATIENT_NAME, ADMISSION_NO):
            if secret.encode("utf-8") in blob:
                print(f"    !! 底稿里漏了患者标识：{secret}")
                return 1
        print("[7] 底稿字节扫描：患者姓名与住院号命中 0 处")
        print(f"底稿：{out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
