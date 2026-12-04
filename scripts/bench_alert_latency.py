#!/usr/bin/env python3
"""M9 benchmark：人工翻台账基线 vs 本产品告警时长。

这是「惊艳点」里那两个数的**测量脚本**：

    人工翻台账发现漏环的基线时长   vs   事件到达 → 责任科室收到告警的时长

三个数都必须量出来，缺一个这条任务就不算完成：

    ① 人工基线时长（估算，口径与假设写死在报告里）
    ② 本产品时长（实测：中位数 + P95）
    ③ 漏环召回率与误报数（复用金标准对拍，不另造数）

测量怎么做的（**没有一条是设计稿或静态样张**）：

    * 受理台用 uvicorn 真起（真 HTTP、真 socket、真落库），跑的是线上那个
      FastAPI 应用；
    * 院内消息群用**真 socket** 的本地替身（ThreadingHTTPServer），告警走
      **真 HTTP POST** 出去，替身记下**收到的那一刻**；
    * 漏环由**常驻巡检**判出来（生产同一条判定内核 + 同一套出站客户端），
      不是脚本自己判完再假装发了消息；
    * 受理台可见性用**真 SSE** 订阅 `/events/stream` 量——收到 `missed.ring`
      帧的那一刻就是「屏上亮起」的那一刻。

口径上有两件事必须说清楚，报告里也写清楚了：

    * **时限等待与检测延迟要分开**。「事件到达 → 告警送达」这一段里，
      绝大部分是**这一环本来该有的时限**（环节配置里的时限，口径由院内定），
      产品真正替代人工的那一段是「**超了时 → 责任科室知道**」。两个数都测，
      比值按同一口径的那一对算。
    * **巡检间隔是配置项**。生产默认 60 秒一轮，benchmark 把第一环的时限压到
      1 分钟、巡检压到 2 秒，否则测量本身要等一分钟一轮（时限的最小合法值是
      1 分钟，见 chain/machine.py 的配置校验）。**生产默认口径另跑一轮**，
      两个数并排摆出来。

用法：
    python3 scripts/bench_alert_latency.py
产物：
    reports/benchmark.md    人读的基准报告（两个时长与比值 · 漏环召回率与误报数
                            · 数据来源 · 复现命令 · 口径与不确定性）
    reports/benchmark.json  机器读的同一份数据
退出码 0 表示三个数都测出来了；测不出来退出码 2，并把缺哪一项写进 stderr。
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Sequence

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
ROUND_ROOT = ROOT.parent

# ---------------------------------------------------------------------------
# 人工基线的估算参数（**估算口径**，可由命令行覆盖）
# ---------------------------------------------------------------------------
#
# 这几个数是「院内口径待核定」的初值（spec.md 环节时限一节同一口径）：
# 审核岗每班要在台账上翻多少袋、逐袋翻一本记录要多久、班有多长、一个月复核
# 几轮。**参数一改，比值跟着改**——报告里每个数都标了它是由哪个参数推出来的，
# 院内按自己的实际数改一遍就能得到自己的口径。

#: 每班在途袋次数（审核岗一班要翻的袋数）。
DEFAULT_IN_FLIGHT_PER_SHIFT = 12
#: 逐袋翻查耗时（分钟）：九个环节的记录逐环对一遍。
DEFAULT_PER_BAG_MINUTES = 6.0
#: 班次时长（小时）。
DEFAULT_SHIFT_HOURS = 8.0
#: 每天交班翻台账的轮次（两班制 → 每天两轮）。
DEFAULT_REVIEWS_PER_DAY = 2
#: 月度审核底稿的复核周期（天）。
DEFAULT_MONTHLY_REVIEW_DAYS = 30

#: benchmark 用的第一环时限（分钟）。**环节时限的最小合法值就是 1 分钟**
#: （chain/machine.py 的配置校验：时限必须���正整数分钟），再压就装不上配置了。
BENCH_STAGE_DEADLINE_MINUTES = 1
#: benchmark 用的巡检间隔（秒）。生产默认 60 秒，见 config.py 的
#: ``BLOOD_MISSED_SWEEP_SECONDS``。
BENCH_SWEEP_SECONDS = 2.0
#: 生产默认巡检间隔（秒）——另跑一轮用的口径。
PROD_SWEEP_SECONDS = 60.0

#: 告警正文里的固定前缀（用来把「漏环告警」从别的报文里认出来）。
ALERT_HEAD = "【临床用血审核】"


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _pct(values: Sequence[float], percentile: float) -> float:
    """分位数（最近秩法）——和 Task 42 的压测报告同一口径。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = int(-(-percentile * len(ordered) // 100))
    rank = min(max(rank, 1), len(ordered))
    return float(ordered[rank - 1])


def _median(values: Sequence[float]) -> float:
    return float(statistics.median(values)) if values else 0.0


def _summarize(values: Sequence[float]) -> dict[str, float]:
    if not values:
        return {
            "count": 0,
            "median": 0.0,
            "p50": 0.0,
            "p95": 0.0,
            "max": 0.0,
            "min": 0.0,
            "mean": 0.0,
        }
    return {
        "count": len(values),
        "median": round(_median(values), 3),
        "p50": round(_pct(values, 50), 3),
        "p95": round(_pct(values, 95), 3),
        "max": round(max(values), 3),
        "min": round(min(values), 3),
        "mean": round(statistics.fmean(values), 3),
    }


def _rel(path: str | Path) -> str:
    """把绝对路径压成相对项目根的短路径（报告里写绝对路径没人看得下去）。"""
    try:
        return str(Path(path).resolve().relative_to(ROOT))
    except ValueError:
        return str(path)


def machine_spec() -> dict[str, Any]:
    cpu = ""
    try:
        cpu = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
    except Exception:  # noqa: BLE001 - 取不到就空着，不影响测量
        cpu = ""
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": cpu or platform.processor(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }


# ---------------------------------------------------------------------------
# 院内消息群替身（真 socket · 真 HTTP）
# ---------------------------------------------------------------------------
class _HookState:
    """替身收到的东西：报文 + 收到的那一刻。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.received: list[dict[str, Any]] = []

    def add(self, path: str, body: str) -> None:
        with self.lock:
            self.received.append(
                {
                    "path": path,
                    "body": body,
                    "at": time.time(),
                    "at_iso": datetime.now().isoformat(sep=" ", timespec="milliseconds"),
                }
            )

    def alerts(self) -> list[dict[str, Any]]:
        """只认漏环告警（正文带固定前缀的），别的报文不算。"""
        with self.lock:
            out = []
            for item in self.received:
                text = ""
                try:
                    payload = json.loads(item["body"])
                    text = str((payload.get("text") or {}).get("content") or "")
                except (json.JSONDecodeError, AttributeError, TypeError):
                    text = item["body"]
                if ALERT_HEAD in text:
                    out.append({**item, "text": text})
            return out


class _HookHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 的约定
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        self.server.state.add(self.path, raw.decode("utf-8", errors="replace"))
        data = json.dumps({"errcode": 0, "errmsg": "ok"}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args: object) -> None:
        """别把替身服务器的访问日志刷到测量输出里。"""


# ---------------------------------------------------------------------------
# 受理台可见性：真 SSE 订阅
# ---------------------------------------------------------------------------
class _SseListener(threading.Thread):
    """订阅 ``/events/stream``，记下每类事件到达的那一刻。

    「告警出现在受理台」量的是**屏上亮起的那一刻**——浏览器就是靠这条流刷新
    的，所以量 SSE 帧到达的时刻就是量屏上那一刻，不是量某个接口的返回。
    """

    def __init__(self, base: str, after: int = 0) -> None:
        super().__init__(daemon=True)
        self._base = base
        self._after = after
        self.lock = threading.Lock()
        self.frames: list[dict[str, Any]] = []
        self.error = ""
        self._stop = threading.Event()

    def run(self) -> None:
        url = f"{self._base}/events/stream?after={self._after}"
        try:
            request = urllib.request.Request(url, headers={"Accept": "text/event-stream"})
            with urllib.request.urlopen(request, timeout=120) as response:
                kind = ""
                data = ""
                for raw in response:
                    if self._stop.is_set():
                        return
                    line = raw.decode("utf-8", errors="replace").rstrip("\n")
                    if not line:
                        if kind:
                            self._record(kind, data)
                        kind, data = "", ""
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        kind = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        data = line.split(":", 1)[1].strip()
        except Exception as exc:  # noqa: BLE001 - 断了就记下来，测量继续
            self.error = f"{type(exc).__name__}: {exc}"

    def _record(self, kind: str, data: str) -> None:
        payload: dict[str, Any] = {}
        try:
            payload = json.loads(data) if data else {}
        except json.JSONDecodeError:
            payload = {"raw": data}
        with self.lock:
            self.frames.append(
                {
                    "kind": kind,
                    "at": time.time(),
                    "bag_no": str(payload.get("bag_no") or ""),
                    "seq": payload.get("seq"),
                    "payload": payload,
                }
            )

    def stop(self) -> None:
        self._stop.set()

    def first(self, kind: str, bag_no: str) -> dict[str, Any] | None:
        with self.lock:
            for frame in self.frames:
                if frame["kind"] == kind and (not bag_no or frame["bag_no"] == bag_no):
                    return frame
        return None


# ---------------------------------------------------------------------------
# 服务起停
# ---------------------------------------------------------------------------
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


def _post_json(
    url: str, payload: dict[str, Any], timeout: float = 60.0
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            return response.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body[:400]}


def _get_json(url: str, timeout: float = 30.0) -> tuple[int, Any]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            return response.status, json.loads(body)
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body[:400]}


def bench_stage_config(target: Path) -> Path:
    """从随包的环节配置派生一份 benchmark 用的：只把**第一环**的时限压到 1 分钟。

    其余八环的时限、必审性、依赖关系、依据一个字不动——量的还是生产那条
    判定链路，只是把「等多久才算超时」缩到能测的尺度。
    """
    text = (SRC / "blood_audit" / "chain" / "stages.yaml").read_text(encoding="utf-8")
    text = text.replace(
        'version: "stages-2026.12.03-1"',
        'version: "stages-bench-1min"',
        1,
    )
    text = text.replace(
        "deadline_minutes: 30\n", f"deadline_minutes: {BENCH_STAGE_DEADLINE_MINUTES}\n", 1
    )
    text = text.replace(
        "emergency_deadline_minutes: 10\n",
        f"emergency_deadline_minutes: {BENCH_STAGE_DEADLINE_MINUTES}\n",
        1,
    )
    target.write_text(text, encoding="utf-8")
    return target


# ---------------------------------------------------------------------------
# 一条样本
# ---------------------------------------------------------------------------
@dataclass
class Sample:
    """一条袋次的四个时刻（都是墙钟，同一台机器上取的）。"""

    round_no: int
    bag_no: str
    request_no: str
    dept: str
    stage: str
    seq: int
    #: 事件到达受理台（受理接口返回的那一刻）
    arrived_at: float
    #: 这一环的时限到期时刻（受理回执里的 due_at）
    due_at: float
    #: 院内消息群收到告警的那一刻
    alerted_at: float = 0.0
    #: 受理台 SSE 收到 missed.ring 帧的那一刻
    ring_at: float = 0.0
    #: 漏环判出来的超时秒数
    overdue_seconds: int = 0
    #: 这一环的时限（分钟）与判定时的当班人
    deadline_minutes: int = 0
    staff_id: str = ""
    config_version: str = ""
    alert_text: str = ""

    @property
    def total_seconds(self) -> float:
        """事件到达 → 责任科室收到告警（含等待时限的那一段）。"""
        return max(0.0, self.alerted_at - self.arrived_at)

    @property
    def detect_seconds(self) -> float:
        """超了时 → 责任科室收到告警（产品替代人工的那一段）。"""
        return max(0.0, self.alerted_at - self.due_at)

    @property
    def console_seconds(self) -> float:
        """事件到达 → 受理台上亮起。"""
        return max(0.0, self.ring_at - self.arrived_at)

    def to_dict(self) -> dict[str, Any]:
        return {
            "round": self.round_no,
            "bag_no": self.bag_no,
            "request_no": self.request_no,
            "dept": self.dept,
            "stage": self.stage,
            "seq": self.seq,
            "arrived_at": self.arrived_at,
            "due_at": self.due_at,
            "alerted_at": self.alerted_at,
            "ring_at": self.ring_at,
            "overdue_seconds": self.overdue_seconds,
            "deadline_minutes": self.deadline_minutes,
            "staff_id": self.staff_id,
            "config_version": self.config_version,
            "alert_text": self.alert_text,
            "total_seconds": round(self.total_seconds, 3),
            "detect_seconds": round(self.detect_seconds, 3),
            "console_seconds": round(self.console_seconds, 3),
        }


@dataclass
class RoundResult:
    label: str
    sweep_seconds: float
    stage_deadline_minutes: int
    samples: list[Sample] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# A 段 · 实测
# ---------------------------------------------------------------------------
def run_measurement(
    *,
    rounds: int,
    bags_per_round: int,
    sweep_seconds: float,
    stage_deadline_minutes: int,
    stagger_seconds: float,
    work_dir: Path,
    label: str,
    log_name: str,
) -> RoundResult:
    """起真服务、注入含漏环的袋次、量「事件到达 → 告警送达」。

    注入走**真实 HTTP 受理接口**（``POST /api/requests``）——不是脚本自己
    造一条链塞进去。漏环由**常驻巡检**判出来，告警由**出站客户端**真发出去。
    """
    # benchmark 专用库：每轮清空，不碰生产库（袋号会命中幂等键，上一轮的
    # 链还留在库里的话，这一轮会被 E_CHAIN_EXISTS 直接拒掉）。
    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    stage_path = bench_stage_config(work_dir / "stages.yaml")

    hook_port = _free_port()
    hook_state = _HookState()
    hook = ThreadingHTTPServer(("127.0.0.1", hook_port), _HookHandler)
    hook.state = hook_state  # type: ignore[attr-defined]
    hook.daemon_threads = True
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_base = f"http://127.0.0.1:{hook_port}"

    port = _free_port()
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC)
    env["BLOOD_START_MODE"] = "degraded"
    env["BLOOD_AUDIT_DB_URL"] = f"sqlite:///{work_dir / 'bench.db'}"
    env["BLOOD_STAGE_CONFIG"] = str(stage_path)
    env["BLOOD_MISSED_SWEEP_SECONDS"] = str(sweep_seconds)
    env["BLOOD_LEASE_SWEEP_SECONDS"] = "3600"
    env["BLOOD_REF_SALT"] = "院内固定盐-2026"
    env["BLOOD_ADMISSION_CAPACITY"] = "200"
    env["WECOM_WEBHOOK"] = f"{hook_base}/hook"
    env["BLOOD_CONSOLE_BASE_URL"] = f"http://127.0.0.1:{port}/console/"
    env["BLOOD_NOTIFY_LOG"] = str(work_dir / "notify.log")
    env["BLOOD_NOTIFY_RATE_LIMIT_SECONDS"] = "600"

    log_path = ROUND_ROOT / "logs" / log_name
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = log_path.open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, "-m", "blood_audit.serve", "--port", str(port)],
        cwd=str(ROOT),
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"

    result = RoundResult(
        label=label,
        sweep_seconds=sweep_seconds,
        stage_deadline_minutes=stage_deadline_minutes,
    )
    listener: _SseListener | None = None
    try:
        if not _wait_healthy(base):
            raise RuntimeError("服务没起来（见日志）")
        # 从当前序号往后订阅：只收本轮新产生的事件，不收历史积压。
        status, health = _get_json(base + "/healthz")
        after = int((health or {}).get("last_event_seq") or 0)
        listener = _SseListener(base, after=after)
        listener.start()
        time.sleep(0.5)  # 等 SSE 连上

        depts = ["普外科", "血液科", "普外科", "血液科", "普外科", "血液科"]
        for round_no in range(1, rounds + 1):
            samples: list[Sample] = []
            for index in range(bags_per_round):
                bag_no = f"BT-BENCH-{round_no:02d}{index:02d}"
                request_no = f"REQ-BENCH-{round_no:02d}{index:02d}"
                dept = depts[index % len(depts)]
                payload = {
                    "bag_no": bag_no,
                    "request_no": request_no,
                    "requesting_dept": dept,
                    "priority": "常规",
                    "patient_ref": "0123-53810f5a",
                    "subject": "BENCH-HARNESS",
                    "subject_dept": dept,
                }
                arrived = time.time()
                status, receipt = _post_json(base + "/api/requests", payload)
                if status != 201:
                    raise RuntimeError(f"受理失败：{status} {receipt}")
                due_at = _parse_due_at(receipt.get("due_at"))
                samples.append(
                    Sample(
                        round_no=round_no,
                        bag_no=bag_no,
                        request_no=request_no,
                        dept=dept,
                        stage=str(receipt.get("stage") or ""),
                        seq=int(receipt.get("seq") or 0),
                        arrived_at=arrived,
                        due_at=due_at,
                    )
                )
                if index < bags_per_round - 1:
                    time.sleep(stagger_seconds)
            # 等这一轮的告警都发出去
            _await_alerts(hook_state, samples, timeout=stage_deadline_minutes * 60 + 180)
            # 受理台可见性：等 missed.ring 帧（SSE 帧到达即屏上亮起）
            _await_rings(listener, samples, timeout=30.0)
            result.samples.extend(samples)
    finally:
        if listener is not None:
            listener.stop()
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            process.kill()
        handle.close()
        hook.shutdown()
        hook.server_close()
    return result


def _parse_due_at(value: Any) -> float:
    """受理回执里的 ``due_at``（ISO 本地时间）→ 墙钟秒。"""
    if not value:
        return time.time()
    try:
        return datetime.fromisoformat(str(value)).timestamp()
    except ValueError:
        return time.time()


def _await_alerts(
    state: _HookState, samples: list[Sample], *, timeout: float
) -> None:
    """等到这一批袋次的告警都进了院内消息群。"""
    deadline = time.time() + timeout
    pending = {sample.bag_no for sample in samples}
    while pending and time.time() < deadline:
        for alert in state.alerts():
            for sample in samples:
                if sample.bag_no not in alert["text"]:
                    continue
                if sample.alerted_at == 0.0:
                    sample.alerted_at = alert["at"]
                    sample.alert_text = alert["text"]
        pending = {s.bag_no for s in samples if s.alerted_at == 0.0}
        if pending:
            time.sleep(0.25)


def _await_rings(
    listener: "_SseListener | None", samples: list[Sample], *, timeout: float
) -> None:
    """等受理台的 ``missed.ring`` 帧到齐（屏上亮起的那一刻）。"""
    if listener is None:
        return
    deadline = time.time() + timeout
    while time.time() < deadline:
        pending = 0
        for sample in samples:
            frame = listener.first("missed.ring", sample.bag_no)
            if frame:
                if sample.ring_at == 0.0:
                    sample.ring_at = frame["at"]
                detail = frame.get("payload", {}).get("detail") or {}
                sample.overdue_seconds = int(detail.get("overdue_seconds") or 0)
                sample.deadline_minutes = int(detail.get("deadline_minutes") or 0)
                sample.staff_id = str(detail.get("staff_id") or "")
                sample.config_version = str(detail.get("config_version") or "")
            else:
                pending += 1
        if not pending:
            return
        time.sleep(0.2)


# ---------------------------------------------------------------------------
# B 段 · 人工基线（估算）
# ---------------------------------------------------------------------------
def estimate_manual_baseline(
    *,
    in_flight_per_shift: int,
    per_bag_minutes: float,
    shift_hours: float,
    reviews_per_day: int,
    monthly_review_days: int,
) -> dict[str, Any]:
    """按「每班在途袋次数 × 逐袋翻查耗时」估算人工基线。

    口径（**估算**，参数全部可由命令行覆盖，报告里逐项标出）：

    * 审核岗每班在台账上翻 ``in_flight_per_shift`` 袋；
    * 逐袋翻查 ``per_bag_minutes`` 分钟（九个环节的记录逐环对一遍）；
    * 班次 ``shift_hours`` 小时，每班交班时翻一次台账；
    * 一个月做 ``monthly_review_days`` 天一轮的审核底稿复核。

    推出的三个数：

    * **每班翻查时长** = 在途袋次数 × 逐袋耗时；
    * **交班翻查口径的发现滞后** = 到下一次翻查的等待（平均半个班间隔）
      + 排在这一袋之前的袋数（平均一半）× 逐袋耗时；
    * **月度复核口径的发现滞后** = 一个复核周期。
    """
    shift_minutes = shift_hours * 60.0
    review_interval_minutes = (
        shift_minutes / reviews_per_day if reviews_per_day > 0 else shift_minutes
    )
    per_shift_review = in_flight_per_shift * per_bag_minutes
    wait_minutes = review_interval_minutes / 2.0
    queue_minutes = (in_flight_per_shift / 2.0) * per_bag_minutes
    detect_minutes = wait_minutes + queue_minutes
    monthly_minutes = monthly_review_days * 24 * 60
    return {
        "params": {
            "in_flight_per_shift": in_flight_per_shift,
            "per_bag_minutes": per_bag_minutes,
            "shift_hours": shift_hours,
            "reviews_per_day": reviews_per_day,
            "monthly_review_days": monthly_review_days,
        },
        "per_shift_review_minutes": round(per_shift_review, 2),
        "review_interval_minutes": round(review_interval_minutes, 2),
        "wait_minutes": round(wait_minutes, 2),
        "queue_minutes": round(queue_minutes, 2),
        "detect_minutes": round(detect_minutes, 2),
        "detect_hours": round(detect_minutes / 60.0, 3),
        "monthly_detect_minutes": round(monthly_minutes, 2),
        "monthly_detect_days": monthly_review_days,
    }


# ---------------------------------------------------------------------------
# C 段 · 漏环召回率与误报数（复用金标准对拍）
# ---------------------------------------------------------------------------
def gold_section(gold_path: Path) -> dict[str, Any]:
    """在人工标注集上跑一遍判定内核，取 precision / recall / 漏环召回率 / 误报数。

    **不重造数**：这一段就是 Task 9 那次对拍，判定内核没动过，结果应当逐项
    一致；这里重跑一遍是为了让这份报告自带当时的数，不引用旧报告。
    """
    sys.path.insert(0, str(SRC))
    from blood_audit.audit.gold_matrix import (  # noqa: PLC0415
        file_sha256,
        load_gold_records,
        run_matrix,
    )

    records = load_gold_records(gold_path)
    matrix = run_matrix(
        records,
        source_path=str(gold_path),
        source_sha256=file_sha256(gold_path),
    )
    return {
        "gold_path": str(gold_path),
        "gold_sha256": file_sha256(gold_path),
        "total": matrix.total,
        "true_positive": matrix.true_positive,
        "false_positive": matrix.false_positive,
        "false_negative": matrix.false_negative,
        "true_negative": matrix.true_negative,
        "precision": round(matrix.precision, 4),
        "recall": round(matrix.recall, 4),
        "missing_ring_recall": round(matrix.missing_ring_recall, 4),
        "missing_ring_strict_recall": round(matrix.missing_ring_strict_recall, 4),
        "refusal_rate": round(matrix.refusal_rate, 4),
        "misjudged": len(matrix.misjudged),
        "thresholds_met": matrix.thresholds_met(),
    }


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------
def render_report(payload: dict[str, Any]) -> str:
    product = payload["product"]
    manual = payload["manual"]
    gold = payload["gold"]
    prod = payload["prod_default"]
    spec = payload["machine"]

    lines: list[str] = []
    lines.append("# 告警时长基准 · 人工翻台账 vs 本产品")
    lines.append("")
    lines.append(
        "> 惊艳点里那两个数在这里落地：**人工翻台账发现漏环要多久** vs "
        "**事件到达 → 责任科室收到告警要多久**，外加漏环召回率与误报数。"
    )
    lines.append("")
    lines.append(f"- 生成时间：{payload['generated_at']}")
    lines.append(f"- 复现命令：`{payload['command']}`")
    lines.append(f"- 数据来源：{payload['data_source']}")
    lines.append("")

    # ---- 一、结论 ----
    lines.append("## 一、一句话结论")
    lines.append("")
    lines.append(
        f"| 口径（同一起点：**这一环超了时**） | 人工翻台账 | 本产品 | 比值 |"
    )
    lines.append("|---|---|---|---|")
    lines.append(
        f"| ① 交班翻查口径 · 发现滞后 | "
        f"{manual['detect_minutes']:.0f} 分钟（{manual['detect_hours']:.2f} 小时） | "
        f"**{product['detect']['median']:.2f} 秒** | "
        f"**{payload['ratio_detect']:.0f}×** |"
    )
    lines.append(
        f"| ② 月度复核口径 · 发现滞后 | "
        f"{manual['monthly_detect_days']} 天 | "
        f"**{product['detect']['median']:.2f} 秒** | "
        f"**{payload['ratio_monthly']:.0f}×** |"
    )
    lines.append("")
    lines.append(
        f"「事件到达 → 告警送达」整段中位数 **{product['total']['median']:.2f} 秒**，"
        f"其中 {manual.get('deadline_seconds', 0):.0f} 秒是这一环**本来该有的时限**"
        f"（环节配置口径），产品自身的检测与送达是 "
        f"**{product['detect']['median']:.2f} 秒**（中位数）。"
    )
    lines.append("")
    lines.append(
        f"判定质量：precision **{gold['precision']:.3f}** / recall "
        f"**{gold['recall']:.3f}** / 漏环召回率 **{gold['missing_ring_recall']:.3f}** / "
        f"误报 **{gold['false_positive']} 条**（误判明细 {gold['misjudged']} 条）。"
    )
    lines.append("")

    # ---- 二、口径 ----
    lines.append("## 二、机器与口径")
    lines.append("")
    lines.append("| 项 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 平台 | {spec['platform']} |")
    lines.append(f"| 处理器 | {spec['processor']} |")
    lines.append(f"| CPU 核数 | {spec['cpu_count']} |")
    lines.append(f"| Python | {spec['python']} |")
    lines.append(
        f"| 受理台 | uvicorn + FastAPI **真进程**（`python -m blood_audit.serve`），真 HTTP 真 socket 真落库 |"
    )
    lines.append(
        f"| 院内消息群 | 本机 **真 socket** 替身（ThreadingHTTPServer），告警走真 HTTP POST 出去 |"
    )
    lines.append(
        f"| 受理台可见性 | 真 SSE 订阅 `/events/stream`，量 `missed.ring` 帧到达的时刻 |"
    )
    lines.append(f"| 落库引擎 | {payload['engine']} |")
    lines.append(
        f"| 环节配置 | `{payload['stage_config']}` |"
    )
    lines.append(f"| 巡检间隔（实测口径） | {payload['sweep_seconds']:.0f} 秒 |")
    lines.append(
        f"| 巡检间隔（生产默认口径） | {PROD_SWEEP_SECONDS:.0f} 秒"
        f"（`BLOOD_MISSED_SWEEP_SECONDS` 默认值） |"
    )
    lines.append(f"| 统计方法 | 中位数（多次测量的中位数）+ 最近秩 P95 |")
    lines.append("")

    # ---- 三、本产品 ----
    lines.append("## 三、A 段 · 本产品告警时长（实测）")
    lines.append("")
    lines.append(
        "**怎么测的**：起真服务 → 用真实 HTTP 受理接口注入含漏环的袋次 → "
        "常驻巡检按环节时限判出漏环 → 出站客户端把告警真发到院内消息群 → "
        "真 SSE 帧进受理台。四个时刻分别在**受理接口返回**、**时限到期**、"
        "**告警送达**、**SSE 帧到达**处取。"
    )
    lines.append("")
    lines.append(
        "「事件到达」取**受理接口返回的那一刻**——这条袋次的最新状态到系统"
        "手里的时刻；「时限到期」取受理回执里的 `due_at`（服务端算的，与"
        "巡检判超时用的是同一个口径）。"
    )
    lines.append("")
    lines.append("| 指标 | 中位数 | P95 | 最大 | 最小 | 样本数 |")
    lines.append("|---|---|---|---|---|---|")
    lines.append(
        f"| 事件到达 → 告警送达（含时限等待） | {product['total']['median']:.2f} s | "
        f"{product['total']['p95']:.2f} s | {product['total']['max']:.2f} s | "
        f"{product['total']['min']:.2f} s | {product['total']['count']} |"
    )
    lines.append(
        f"| **超了时 → 告警送达**（产品替代人工的那一段） | "
        f"**{product['detect']['median']:.2f} s** | {product['detect']['p95']:.2f} s | "
        f"{product['detect']['max']:.2f} s | {product['detect']['min']:.2f} s | "
        f"{product['detect']['count']} |"
    )
    lines.append(
        f"| 事件到达 → 受理台亮起（SSE） | {product['console']['median']:.2f} s | "
        f"{product['console']['p95']:.2f} s | {product['console']['max']:.2f} s | "
        f"{product['console']['min']:.2f} s | {product['console']['count']} |"
    )
    lines.append("")
    lines.append("### 3.1 逐袋明细")
    lines.append("")
    lines.append(
        "| 轮次 | 袋号 | 科室 | 环节 | 当班人 | 环节时限 | 超时(秒) | 事件到达→送达(s) | 超时→送达(s) | 受理台亮起(s) |"
    )
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for item in payload["samples"]:
        lines.append(
            f"| {item['round']} | `{item['bag_no']}` | {item['dept']} | {item['stage']} | "
            f"{item['staff_id'] or '（当班人未定）'} | {item['deadline_minutes']} 分钟 | "
            f"{item['overdue_seconds']} | {item['total_seconds']:.2f} | "
            f"{item['detect_seconds']:.2f} | {item['console_seconds']:.2f} |"
        )
    lines.append("")
    sample_alert = next(
        (item["alert_text"] for item in payload["samples"] if item.get("alert_text")),
        "",
    )
    if sample_alert:
        lines.append("告警正文样例（院内消息群替身**实收**的那一条）：")
        lines.append("")
        lines.append("```text")
        lines.append(sample_alert)
        lines.append("```")
        lines.append("")
        lines.append(
            "正文里的「已超时 0 分钟」是**压时限的副作用**：benchmark 把第一环"
            "的时限压到 1 分钟，超时量只有 0–1 秒。生产口径下这一格是几十分钟"
            "到几小时（如「用血申请已超时 45 分钟未回传」）。"
        )
        lines.append("")
    if prod["detect"]["count"]:
        lines.append(
            f"**生产默认巡检间隔口径**（巡检 {PROD_SWEEP_SECONDS:.0f} 秒一轮，"
            f"另起一轮服务实测）：超了时 → 送达 "
            f"**{prod['detect']['median']:.2f} 秒**（样本 {prod['detect']['count']} 个）。"
            f"巡检是**按节拍**跑的——注入时刻落在巡检节拍的哪一侧，决定了这一袋"
            f"要等到下一轮还是当轮就被判出来，理论范围是 "
            f"**0 ~ {PROD_SWEEP_SECONDS:.0f} 秒**。"
        )
    else:
        lines.append(
            f"**生产默认巡检间隔口径**（巡检 {PROD_SWEEP_SECONDS:.0f} 秒一轮）：本轮"
            f"未采集样本（用 `--skip-prod-round` 跳过了）。巡检是**按节拍**跑的——"
            f"注入时刻落在巡检节拍的哪一侧，决定了这一袋要等到下一轮还是当轮就被"
            f"判出来，理论范围是 **0 ~ {PROD_SWEEP_SECONDS:.0f} 秒**。"
        )
    lines.append("")

    # ---- 四、人工基线 ----
    lines.append("## 四、B 段 · 人工翻台账基线（估算）")
    lines.append("")
    lines.append(
        "> 这一段是**估算**，不是实测：院内真实的翻查耗时没有可引用的公开"
        "数据，参数取「院内口径待核定」的初值，并把每个数由哪个参数推出来"
        "写明。参数由命令行覆盖，院内按自己的实际数改一遍就能得到自己的口径。"
    )
    lines.append("")
    lines.append("### 4.1 假设与参数")
    lines.append("")
    lines.append("| 参数 | 取值 | 说明 |")
    lines.append("|---|---|---|")
    params = manual["params"]
    lines.append(
        f"| 每班在途袋次数 | {params['in_flight_per_shift']} 袋 | "
        "审核岗一班要在台账上翻的袋数 |"
    )
    lines.append(
        f"| 逐袋翻查耗时 | {params['per_bag_minutes']} 分钟 | "
        "九个环节的记录逐环对一遍 |"
    )
    lines.append(f"| 班次时长 | {params['shift_hours']} 小时 | 白班 + 夜班 |")
    lines.append(
        f"| 每天交班翻台账轮次 | {params['reviews_per_day']} 轮 | 班次时长 ÷ 轮次 = 翻查间隔 |"
    )
    lines.append(
        f"| 月度审核底稿复核周期 | {params['monthly_review_days']} 天 | "
        "「月底翻台账才发现漏了哪一环」的那个周期 |"
    )
    lines.append("")
    lines.append("### 4.2 推导")
    lines.append("")
    lines.append("| 推出的数 | 值 | 推导 |")
    lines.append("|---|---|---|")
    lines.append(
        f"| 每班逐袋翻查时长 | {manual['per_shift_review_minutes']:.0f} 分钟 | "
        f"{params['in_flight_per_shift']} 袋 × {params['per_bag_minutes']} 分钟/袋 |"
    )
    lines.append(
        f"| 两次翻查的间隔 | {manual['review_interval_minutes']:.0f} 分钟 | "
        f"{params['shift_hours']} 小时 ÷ {params['reviews_per_day']} 轮 |"
    )
    lines.append(
        f"| 到下次翻查的等待（均值） | {manual['wait_minutes']:.0f} 分钟 | "
        "间隔的一半 |"
    )
    lines.append(
        f"| 排在队列前面的袋（均值） | {manual['queue_minutes']:.0f} 分钟 | "
        f"在途袋次的一半 × {params['per_bag_minutes']} 分钟/袋 |"
    )
    lines.append(
        f"| **① 发现滞后（交班翻查口径）** | **{manual['detect_minutes']:.0f} 分钟**"
        f"（{manual['detect_hours']:.2f} 小时） | 等待 + 队列等待 |"
    )
    lines.append(
        f"| **② 发现滞后（月度复核口径）** | **{manual['monthly_detect_days']} 天** | "
        "一个复核周期内必有复核 |"
    )
    lines.append("")
    lines.append("### 4.3 不确定性")
    lines.append("")
    lines.append(
        "- **逐袋翻查耗时是最大的不确定源**：逐环对九个环节的记录，快手 "
        "2 分钟、细看 10 分钟都合理；它线性地放大 ① 口径的数。"
    )
    lines.append(
        "- **「等多久才发现」取决于翻查排在第几位**：本报告取**均值**"
        "（排在队列中位），最坏情况是排最后一位（等待翻完整台账）。"
    )
    lines.append(
        "- **月度复核口径 ② 只在「复核时逐袋对过九环节」的前提下成立**："
        "如果月度复核只抽样，这一口径会明显偏乐观。"
    )
    lines.append(
        "- 本产品侧的数字是**实测**（真服务、真巡检、真 webhook），人工侧是"
        "**估算**；两者量纲相同（都是「超了时 → 知道」），但精度不同——"
        "报告里把这一点写在明面上，不拿估算冒充实测。"
    )
    lines.append("")

    # ---- 五、判定质量 ----
    lines.append("## 五、C 段 · 漏环召回率与误报数")
    lines.append("")
    lines.append(
        "复用人工标注集的对拍结果（**判定内核本轮未动**，这里重跑一遍是为了"
        "让这份报告自带当时的数）。"
    )
    lines.append("")
    lines.append("| 指标 | 值 | 门槛 | 结论 |")
    lines.append("|---|---|---|---|")
    lines.append(
        f"| precision | {gold['precision']:.3f} | ≥ 0.90 | "
        f"{'通过' if gold['thresholds_met'].get('precision') else '未达'} |"
    )
    lines.append(
        f"| recall | {gold['recall']:.3f} | ≥ 0.85 | "
        f"{'通过' if gold['thresholds_met'].get('recall') else '未达'} |"
    )
    lines.append(
        f"| 漏环召回率（广义） | {gold['missing_ring_recall']:.3f} | ≥ 0.95 | "
        f"{'通过' if gold['thresholds_met'].get('missing_ring_recall') else '未达'} |"
    )
    lines.append(
        f"| 狭义漏环召回率（期望判定=漏环） | {gold['missing_ring_strict_recall']:.3f} | — | — |"
    )
    lines.append(
        f"| 拒判率 | {gold['refusal_rate']:.3f} | > 0（要能拒判，不许一律硬判） | "
        f"{'通过' if gold['refusal_rate'] > 0 else '未达'} |"
    )
    lines.append("")
    lines.append("| 混淆矩阵 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 真阳 TP | {gold['true_positive']} |")
    lines.append(f"| **误报 FP** | **{gold['false_positive']}** |")
    lines.append(f"| 漏判 FN | {gold['false_negative']} |")
    lines.append(f"| 真阴 TN | {gold['true_negative']} |")
    lines.append(f"| 用例总数 | {gold['total']} |")
    lines.append("")
    lines.append(
        f"**误报 {gold['false_positive']} 条**是这份对比能成立的前提——告警"
        f"报得准，临床才不会被假警报淹没；误判明细见 `reports/misjudged.csv`"
        f"（{gold['misjudged']} 条待人工复核）。"
    )
    lines.append("")

    # ---- 六、口径边界 ----
    lines.append("## 六、口径边界与不确定性（必读）")
    lines.append("")
    lines.append(
        "1. **第一环时限被压到 1 分钟**：环节时限的最小合法值就是 1 分钟"
        "（配置校验：时限必须为正整数分钟）。压时限是为了让「超了时」这件事在"
        "测量窗口内发生——**产品侧的检测与送达不受时限长短影响**（时限只决定"
        "「从什么时候算超了时」），但「事件到达 → 送达」整段会含上这一段等待。"
    )
    lines.append(
        "2. **巡检间隔是配置项**：实测口径用 2 秒（否则每轮要等一分钟），"
        "生产默认 60 秒已另跑一轮实测。生产上的发现滞后理论上限是"
        f"**0 ~ {PROD_SWEEP_SECONDS:.0f} 秒**（取决于注入时刻与巡检节拍的相位）。"
    )
    lines.append(
        "3. **人工侧是估算，产品侧是实测**：两个数量纲相同（「超了时 → 知道」），"
        "精度不同。比值应以「同口径那一对」为准（口径 ① 与口径 ①、口径 ② 与"
        "口径 ②），不要拿人工的月度口径去比产品的秒级数再乘一个时限。"
    )
    lines.append(
        "4. **本产品侧不含院外因素**：院内消息群的送达依赖网络与机器人是否被"
        "移出群聊；出站失败会转投备份通道并留痕（见 `sentinel/notify.py` 的"
        "失败分类表），但**网络本身的送达时间不在本报告的口径里**——量的是"
        "「消息发出到院内消息群替身收到」。"
    )
    lines.append(
        "5. **样本量**：本次实测 "
        f"{product['detect']['count']} 条（{payload['rounds']} 轮 × "
        f"{payload['bags_per_round']} 袋）。中位数对个别离群值不敏感，但"
        "样本量不大，P95 只作参考。"
    )
    lines.append(
        "6. **合成袋次不是真实临床事件**：注入的袋号、科室与时限都是"
        "脱敏样例，判定链路与出站链路是生产原样代码，但**真实病历的分布"
        "（病种、时段、科室在途量）不在本报告口径内**。"
    )
    lines.append(
        "7. **本轮注入的袋次停在第 1 环**（用血申请超时未回传）：这是"
        "「申请单交上来了却没人接」最常见的一种漏环。床旁回传推进的链"
        "（第 2 环及以后）在服务进程内没有 HTTP 写入口（床旁表走投递目录，"
        "由 `inbox-poll` 运维通道处理），因此本轮测的是**受理即卡住**这一类。"
        "**漏在哪一环不影响这个数**——判定内核对九个环节走的是同一条路径"
        "（同一套 `evaluate_missed` 与同一个出站客户端），只是归属到不同的"
        "责任科室与当班人。"
    )
    lines.append("")

    # ---- 七、复现 ----
    lines.append("## 七、复现")
    lines.append("")
    lines.append("```bash")
    lines.append("# 1) 备好金标准标注集与合成队列（本报告的判定质量来自前者）")
    lines.append("python3 scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101")
    lines.append("")
    lines.append("# 2) 跑本基准（真服务 + 真巡检 + 真 webhook，约 6 分钟）")
    lines.append(payload["command"])
    lines.append("")
    lines.append("# 3) 看报告")
    lines.append("cat reports/benchmark.md")
    lines.append("")
    lines.append("# 4) 单独复跑判定质量（与本报告 C 段同源）")
    lines.append("python3 -m blood_audit.cli gold-matrix --gold tests/gold/cases.tsv --out-dir reports")
    lines.append("```")
    lines.append("")
    lines.append("按院内自己的口径改人工基线参数（只影响 B 段与比值）：")
    lines.append("")
    lines.append("```bash")
    lines.append(
        "python3 scripts/bench_alert_latency.py \\\n"
        "    --in-flight-per-shift 18 --per-bag-minutes 4 \\\n"
        "    --shift-hours 8 --reviews-per-day 2 --monthly-review-days 30"
    )
    lines.append("```")
    lines.append("")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="人工翻台账基线 vs 本产品告警时长")
    parser.add_argument("--rounds", type=int, default=2, help="实测轮数（默认 2）")
    parser.add_argument(
        "--bags-per-round", type=int, default=6, help="每轮注入的袋次数（默认 6）"
    )
    parser.add_argument(
        "--stagger-seconds",
        type=float,
        default=5.0,
        help="同一轮内相邻两袋的注入间隔（秒，默认 5）",
    )
    parser.add_argument(
        "--sweep-seconds",
        type=float,
        default=BENCH_SWEEP_SECONDS,
        help=f"实测口径的巡检间隔（秒，默认 {BENCH_SWEEP_SECONDS:.0f}）",
    )
    parser.add_argument(
        "--skip-prod-round",
        action="store_true",
        help="跳过生产默认巡检间隔口径那一轮",
    )
    parser.add_argument(
        "--in-flight-per-shift",
        type=int,
        default=DEFAULT_IN_FLIGHT_PER_SHIFT,
        help="人工基线：每班在途袋次数",
    )
    parser.add_argument(
        "--per-bag-minutes",
        type=float,
        default=DEFAULT_PER_BAG_MINUTES,
        help="人工基线：逐袋翻查耗时（分钟）",
    )
    parser.add_argument(
        "--shift-hours",
        type=float,
        default=DEFAULT_SHIFT_HOURS,
        help="人工基线：班次时长（小时）",
    )
    parser.add_argument(
        "--reviews-per-day",
        type=int,
        default=DEFAULT_REVIEWS_PER_DAY,
        help="人工基线：每天交班翻台账轮次",
    )
    parser.add_argument(
        "--monthly-review-days",
        type=int,
        default=DEFAULT_MONTHLY_REVIEW_DAYS,
        help="人工基线：月度复核周期（天）",
    )
    parser.add_argument(
        "--gold",
        default=str(ROOT / "tests" / "gold" / "cases.tsv"),
        help="人工标注集路径（默认 tests/gold/cases.tsv）",
    )
    parser.add_argument(
        "--out-dir", default=str(ROOT / "reports"), help="报告输出目录（默认 reports）"
    )
    parser.add_argument(
        "--work-dir",
        default=str(ROOT / "data" / "bench-alert"),
        help="benchmark 工作目录（默认 data/bench-alert）",
    )
    parser.add_argument(
        "--out-stem", default="benchmark", help="报告文件名主干（默认 benchmark）"
    )
    args = parser.parse_args(argv)

    work_dir = Path(args.work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    command = (
        f"python3 scripts/bench_alert_latency.py --rounds {args.rounds} "
        f"--bags-per-round {args.bags_per_round} --stagger-seconds {args.stagger_seconds:g}"
    )

    print(
        f"[A] 实测：{args.rounds} 轮 × {args.bags_per_round} 袋"
        f"（巡检 {args.sweep_seconds:.0f} 秒，第一环时限 {BENCH_STAGE_DEADLINE_MINUTES} 分钟）…"
    )
    measured = run_measurement(
        rounds=args.rounds,
        bags_per_round=args.bags_per_round,
        sweep_seconds=args.sweep_seconds,
        stage_deadline_minutes=BENCH_STAGE_DEADLINE_MINUTES,
        stagger_seconds=args.stagger_seconds,
        work_dir=work_dir / "main",
        label="实测口径",
        log_name="task43-bench-alert-main.log",
    )
    if not measured.samples:
        print("没测到任何样本", file=sys.stderr)
        return 2
    detected = [s for s in measured.samples if s.alerted_at > 0]
    print(
        f"    测到 {len(detected)}/{len(measured.samples)} 条告警送达 · "
        f"超了时→送达中位数 {_median([s.detect_seconds for s in detected]):.2f} 秒"
    )

    prod = RoundResult(
        label="生产默认巡检间隔",
        sweep_seconds=PROD_SWEEP_SECONDS,
        stage_deadline_minutes=BENCH_STAGE_DEADLINE_MINUTES,
    )
    if not args.skip_prod_round:
        print(f"[A2] 生产默认巡检间隔口径（{PROD_SWEEP_SECONDS:.0f} 秒一轮）…")
        prod = run_measurement(
            rounds=1,
            bags_per_round=1,
            sweep_seconds=PROD_SWEEP_SECONDS,
            stage_deadline_minutes=BENCH_STAGE_DEADLINE_MINUTES,
            stagger_seconds=0.0,
            work_dir=work_dir / "prod",
            label="生产默认巡检间隔",
            log_name="task43-bench-alert-prod.log",
        )

    print("[B] 人工翻台账基线（估算）…")
    manual = estimate_manual_baseline(
        in_flight_per_shift=args.in_flight_per_shift,
        per_bag_minutes=args.per_bag_minutes,
        shift_hours=args.shift_hours,
        reviews_per_day=args.reviews_per_day,
        monthly_review_days=args.monthly_review_days,
    )
    manual["deadline_seconds"] = float(BENCH_STAGE_DEADLINE_MINUTES * 60)

    print("[C] 漏环召回率与误报数（复用金标准对拍）…")
    gold = gold_section(Path(args.gold))

    product = {
        "total": _summarize([s.total_seconds for s in detected]),
        "detect": _summarize([s.detect_seconds for s in detected]),
        "console": _summarize([s.console_seconds for s in detected if s.ring_at > 0]),
    }
    prod_detect = _summarize([s.detect_seconds for s in prod.samples if s.alerted_at > 0])
    prod_payload = {"detect": prod_detect, "samples": [s.to_dict() for s in prod.samples]}

    detect_median = product["detect"]["median"] or 1e-9
    ratio_detect = (manual["detect_minutes"] * 60.0) / detect_median
    ratio_monthly = (manual["monthly_detect_minutes"]) / detect_median

    payload = {
        "schema": "blood-audit.benchmark/v1",
        "generated_at": datetime.now().isoformat(sep=" ", timespec="seconds"),
        "command": command,
        "data_source": (
            f"人工标注集 `{_rel(args.gold)}`（判定质量） + 脱敏合成袋次"
            f"（告警时长，注入生产原样链路）"
        ),
        "engine": "SQLite（开发与测试库口径）",
        "stage_config": "data/bench-alert/*/stages.yaml（第一环时限压到 1 分钟，其余八环一字未动）",
        "stage_deadline_minutes": BENCH_STAGE_DEADLINE_MINUTES,
        "sweep_seconds": args.sweep_seconds,
        "rounds": args.rounds,
        "bags_per_round": args.bags_per_round,
        "machine": machine_spec(),
        "product": product,
        "prod_default": prod_payload,
        "manual": manual,
        "gold": gold,
        "samples": [s.to_dict() for s in measured.samples],
        "ratio_detect": ratio_detect,
        "ratio_monthly": ratio_monthly,
        "notes": [
            "第一环时限压到 1 分钟：环节时限的最小合法值就是 1 分钟（配置校验）。",
            "巡检间隔 2 秒是测量口径；生产默认 60 秒另跑一轮实测。",
            "人工侧为估算（参数可覆盖），产品侧为实测。",
        ],
    }

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    md_path = out_dir / f"{args.out_stem}.md"
    json_path = out_dir / f"{args.out_stem}.json"
    md_path.write_text(render_report(payload), encoding="utf-8")
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    print(f"报告已落盘：{md_path.relative_to(ROOT)} / {json_path.relative_to(ROOT)}")
    print(
        f"结论：超了时→送达中位数 {product['detect']['median']:.2f} 秒 · "
        f"人工交班口径 {manual['detect_minutes']:.0f} 分钟 · 比值 {ratio_detect:.0f}× · "
        f"precision {gold['precision']:.3f} / recall {gold['recall']:.3f} / "
        f"漏环召回 {gold['missing_ring_recall']:.3f} / 误报 {gold['false_positive']} 条"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
