#!/usr/bin/env python3
"""M9 压测：1000 条在途袋次 + 并发 200 次床旁回传。

这是「惊艳点」里那个数字的**测量脚本**：受理台在真实量级下不塌。

三段压测：

    A. 受理吞吐 —— 1000 袋次经**真实 HTTP 接口**进链（真 uvicorn、真路由、
       真落库），量受理延迟分位数与 QPS；
    B. 并发回传 —— 200 张床旁回传单**并发**打进同一个受理台服务，走的是
       生产上那条「投递表 → 归一成袋链 → 推进环节 → 落事件链」的原样代码，
       量**环节推进延迟**的分位数与错误率；
    C. 页面不塌 —— 压测持续期间用 Chromium 真渲染受理台首屏，量首屏渲染
       时间、总览表行数与分页是否生效，并确认首屏可交互（点得开详情抽屉）。

用法：
    python3 scripts/bench_scale.py --bags 1000 --concurrency 200
产物：
    reports/scale-bench.md    人读的压测报告（机器规格 · 数据规模 · 分位延迟 ·
                              错误率 · 首屏 · 复现命令 · 门槛判定）
    reports/scale-bench.json  机器读的同一份数据
    docs/screenshots/console-scale-load.png
                              压测期间的受理台首屏真实截图
退出码 0 表示全部门槛通过；门槛不过时退出码 2，并把不达标项写进报告。
"""

from __future__ import annotations

import argparse
import csv
import io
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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"

#: 合成队列的投递表编码（与院内床旁回传单一致：GB18030，含生僻字）。
DELIVERY_ENCODING = "gb18030"

#: 环节推进延迟的门槛（毫秒）——spec.md「容量与存储演进」一节写死。
DEFAULT_THRESHOLD_MS = 300.0

#: 首屏渲染门槛（毫秒）：超过这个数，审核岗早交班打开屏就得干等。
FIRST_SCREEN_THRESHOLD_MS = 3000.0


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _pct(values: Sequence[float], percentile: float) -> float:
    """分位数（最近秩法）。

    最近秩而不是插值：压测报告里的 P95 是「实测第几慢」，插值出来的数
    现场复现不了。样本量小时两者差别大，取最近秩更诚实。
    """
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = int(-(-percentile * len(ordered) // 100))  # 向上取整
    rank = min(max(rank, 1), len(ordered))
    return float(ordered[rank - 1])


def _summarize(values: Sequence[float]) -> dict[str, float]:
    if not values:
        return {"count": 0, "p50": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "mean": 0.0}
    return {
        "count": len(values),
        "p50": round(_pct(values, 50), 2),
        "p95": round(_pct(values, 95), 2),
        "p99": round(_pct(values, 99), 2),
        "max": round(max(values), 2),
        "mean": round(statistics.fmean(values), 2),
    }


def _resolve_db_url(args: argparse.Namespace, work_dir: Path) -> tuple[str, str]:
    """定下压测用的落库，返回 ``(连接串, 引擎说明)``。

    产品在生产上跑 PostgreSQL，开发与测试用 SQLite（见 spec.md「进程」一节）。
    两种引擎的**写并发**差别很大：SQLite 只有一个写者，200 张床旁回传同一
    时刻落库会被**串行化**；PostgreSQL 才是生产口径。所以两种都得能跑，
    报告里把引擎写清楚——数字离开引擎就没法解释。
    """
    if getattr(args, "pg_embedded", False):
        try:
            import pgserver  # 可选依赖：pip install pgserver
        except ImportError as exc:  # pragma: no cover - 环境问题
            raise SystemExit(
                "内嵌 PostgreSQL 需要先装 pgserver：pip install pgserver"
            ) from exc
        data_dir = work_dir / "pgdata"
        shutil.rmtree(data_dir, ignore_errors=True)
        data_dir.mkdir(parents=True, exist_ok=True)
        server = pgserver.get_server(data_dir, cleanup_mode=None)
        return server.get_uri(), "PostgreSQL（内嵌，生产库口径）"
    if getattr(args, "db_url", None):
        return args.db_url, "PostgreSQL（指定连接串，生产库口径）"
    db_path = work_dir / "scale.db"
    return f"sqlite:///{db_path}", "SQLite（开发与测试库口径）"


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


def _post_json(url: str, payload: dict[str, Any], timeout: float = 60.0) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body[:400]}


def _get_json(url: str, timeout: float = 60.0) -> tuple[int, Any]:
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


# ---------------------------------------------------------------------------
# 合成队列读取
# ---------------------------------------------------------------------------
@dataclass
class BagSheet:
    """一袋血的床旁回传单（主行 + 观察续行）。"""

    bag_no: str
    rows: list[list[str]]
    request_no: str = ""
    dept: str = ""
    priority: str = "常规"
    emergency: bool = False
    abo: str = ""
    rhd: str = ""
    volume_ml: int | None = None
    product_code: str = ""


def _column_index(header: Sequence[str], name: str) -> int:
    try:
        return list(header).index(name)
    except ValueError:
        return -1


def load_delivery(path: Path) -> tuple[list[str], list[list[str]]]:
    """读床旁投递表（GB18030，含生僻字）。返回表头与数据行。"""
    text = path.read_bytes().decode(DELIVERY_ENCODING)
    reader = csv.reader(io.StringIO(text))
    rows = [row for row in reader if any(cell.strip() for cell in row)]
    if not rows:
        raise SystemExit(f"投递表是空的：{path}")
    return rows[0], rows[1:]


def group_by_bag(header: Sequence[str], rows: Sequence[Sequence[str]]) -> list[BagSheet]:
    """按袋号归并成一张张回传单。

    袋号栏空着的行是**上一袋的续行**（现场手工表就是一笔袋号下面挂几行
    观察）——归并规则与受理层的 ``file_adapter`` 一致：同一个袋号的行**不
    要求相邻**，隔开的几笔也要并进同一条链（合成队列里「同袋两申请」那类
    形态就是这么排的）。
    """
    idx_bag = _column_index(header, "袋号")
    idx_request = _column_index(header, "申请单号")
    idx_dept = _column_index(header, "申请科室")
    idx_priority = _column_index(header, "优先级")
    idx_emergency = _column_index(header, "急救标志")
    idx_abo = _column_index(header, "血型ABO")
    idx_rhd = _column_index(header, "血型RhD")
    idx_volume = _column_index(header, "容量(ml)")
    idx_product = _column_index(header, "产品编码")

    sheets: list[BagSheet] = []
    by_bag: dict[str, BagSheet] = {}
    for row in rows:
        cells = list(row) + [""] * (len(header) - len(row))
        bag_no = cells[idx_bag].strip() if idx_bag >= 0 else ""
        if bag_no:
            sheet = by_bag.get(bag_no)
            if sheet is None:
                sheet = BagSheet(bag_no=bag_no, rows=[])
                sheet.request_no = cells[idx_request].strip() if idx_request >= 0 else ""
                sheet.dept = cells[idx_dept].strip() if idx_dept >= 0 else ""
                sheet.priority = cells[idx_priority].strip() if idx_priority >= 0 else "常规"
                sheet.emergency = (
                    cells[idx_emergency].strip() if idx_emergency >= 0 else ""
                ) in {"是", "Y", "y", "1", "true"}
                sheet.abo = cells[idx_abo].strip() if idx_abo >= 0 else ""
                sheet.rhd = cells[idx_rhd].strip() if idx_rhd >= 0 else ""
                raw_volume = cells[idx_volume].strip() if idx_volume >= 0 else ""
                sheet.volume_ml = int(raw_volume) if raw_volume.isdigit() else None
                sheet.product_code = cells[idx_product].strip() if idx_product >= 0 else ""
                by_bag[bag_no] = sheet
                sheets.append(sheet)
            sheet.rows.append(cells)
        elif sheets:
            sheets[-1].rows.append(cells)
    return sheets


def write_sheet(path: Path, header: Sequence[str], sheet: BagSheet) -> None:
    """把一张回传单落成投递表文件（GB18030，与床旁丢进来的表同格式）。"""
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(list(header))
    writer.writerows(sheet.rows)
    path.write_bytes(buffer.getvalue().encode(DELIVERY_ENCODING))


# ---------------------------------------------------------------------------
# 压测三段
# ---------------------------------------------------------------------------
@dataclass
class AcceptResult:
    latencies: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    status_counts: dict[str, int] = field(default_factory=dict)
    elapsed: float = 0.0

    @property
    def ok(self) -> int:
        return len(self.latencies)

    @property
    def error_rate(self) -> float:
        total = self.ok + len(self.errors)
        return round(len(self.errors) / total, 6) if total else 0.0

    @property
    def qps(self) -> float:
        return round(self.ok / self.elapsed, 2) if self.elapsed > 0 else 0.0


def stage_accept(
    base: str, sheets: Sequence[BagSheet], workers: int
) -> AcceptResult:
    """A 段：1000 袋次经真实 HTTP 受理接口进链。"""
    url = base + "/api/requests"
    result = AcceptResult()
    lock = threading.Lock()
    counter = {"index": 0}

    def worker() -> None:
        while True:
            with lock:
                index = counter["index"]
                counter["index"] += 1
            if index >= len(sheets):
                return
            sheet = sheets[index]
            payload = {
                "bag_no": sheet.bag_no,
                "request_no": sheet.request_no,
                "requesting_dept": sheet.dept,
                "priority": sheet.priority or "常规",
                "emergency": sheet.emergency,
                "abo": sheet.abo,
                "rhd": sheet.rhd,
                "volume_ml": sheet.volume_ml,
                "product_code": sheet.product_code,
                "subject": "压测受理",
                "subject_dept": sheet.dept,
            }
            started = time.perf_counter()
            try:
                status, body = _post_json(url, payload)
            except Exception as exc:  # noqa: BLE001 - 压测要统计所有失败
                with lock:
                    result.errors.append(f"{sheet.bag_no}: {exc!r}")
                    result.status_counts["exception"] = result.status_counts.get("exception", 0) + 1
                continue
            elapsed_ms = (time.perf_counter() - started) * 1000
            with lock:
                result.status_counts[str(status)] = result.status_counts.get(str(status), 0) + 1
                if 200 <= status < 300:
                    result.latencies.append(elapsed_ms)
                else:
                    code = body.get("code") if isinstance(body, dict) else ""
                    result.errors.append(f"{sheet.bag_no}: HTTP {status} {code}")

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        list(pool.map(lambda _: worker(), range(max(1, workers))))
    result.elapsed = time.perf_counter() - started
    return result


def stage_sustained_accept(
    base: str, workers: int, deadline: float, start_index: int = 900000
) -> dict[str, Any]:
    """C 段用的持续负载：一直往受理接口打**新的**用血申请。

    为什么不是反复重投同一批表：同一批表重投会命中幂等键，第二轮起不再产生
    新事件，负载越跑越轻——那不是压测，是空转。这里每轮换新袋号，接口、
    落库、事件链与总览表都是真在动，首屏采集落在**真负载**上。
    """
    url = base + "/api/requests"
    lock = threading.Lock()
    counter = {"n": 0}
    ok = {"n": 0}
    err = {"n": 0}

    def worker() -> None:
        while time.time() < deadline:
            with lock:
                index = counter["n"]
                counter["n"] += 1
            bag_no = f"BT-BENCH-LOAD-{start_index + index}"
            payload = {
                "bag_no": bag_no,
                "request_no": f"ZY-BENCH-{start_index + index}",
                "requesting_dept": "普外科",
                "priority": "常规",
                "emergency": False,
                "abo": "A",
                "rhd": "阳性",
                "volume_ml": 400,
                "product_code": "RED-CELL-01",
                "subject": "压测负载",
                "subject_dept": "普外科",
            }
            try:
                status, _body = _post_json(url, payload, timeout=30)
            except Exception:  # noqa: BLE001 - 负载只要能打出去
                status = 0
            with lock:
                if 200 <= status < 300:
                    ok["n"] += 1
                else:
                    err["n"] += 1

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        list(pool.map(lambda _: worker(), range(max(1, workers))))
    return {
        "accepted": ok["n"],
        "failed": err["n"],
        "elapsed_s": round(time.perf_counter() - started, 3),
    }


def stage_returns_multiproc(
    args: argparse.Namespace,
    db_url: str,
    header: Sequence[str],
    sheets: Sequence[BagSheet],
    out_dir: Path,
) -> dict[str, Any]:
    """多进程部署口径：起 N 个**进程**各扛 1/N 的并发回传，合并样本。

    为什么必须是进程：受理台是 CPython 服务，一个进程一把 GIL。200 路并发
    回传的 CPU 开销在单进程里排成一条队，队尾等的就是 GIL。院内的解法是
    多进程部署（uvicorn workers / gunicorn），把一条队拆成 N 条——这一跑
    量出来到底是几倍。
    """
    procs = max(2, int(args.procs))
    share = max(1, args.concurrency // procs)
    children: list[Any] = []
    samples: list[float] = []
    errors: list[str] = []
    stages = 0
    for index in range(procs):
        offset = index * share
        if offset >= len(sheets):
            break
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--returns-only",
            "--concurrency",
            str(share),
            "--bag-offset",
            str(offset),
            "--db-url",
            db_url,
            "--out-dir",
            str(out_dir),
            "--out-stem",
            f"{args.out_stem}-proc{index}",
            "--work-dir",
            str(Path(args.work_dir) / f"proc{index}"),
        ]
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SRC) + os.pathsep + env.get("PYTHONPATH", "")
        children.append(subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
    for index, child in enumerate(children):
        out, _ = child.communicate(timeout=900)
        if child.returncode != 0:
            errors.append(f"子进程 {index} 退出码 {child.returncode}：{(out or b'').decode('utf-8', 'replace')[-300:]}")
            continue
        path = out_dir / f"{args.out_stem}-proc{index}.returns.json"
        if not path.is_file():
            errors.append(f"子进程 {index} 没落样本文件")
            continue
        data = json.loads(path.read_text(encoding="utf-8"))
        samples.extend(float(x) for x in data.get("latencies", []))
        errors.extend(data.get("error_samples", []))
        stages += int(data.get("stages") or 0)
        # 中间样本文件合并完就删：报告目录只留最终产物
        try:
            path.unlink()
        except OSError:
            pass
    return {
        "procs": len(children),
        "share": share,
        "latencies": samples,
        "errors": errors,
        "stages": stages,
    }


def run_returns_only(args: argparse.Namespace) -> int:
    """``--returns-only``：只跑 B 段并发回传，把**原始延迟样本**落盘。

    多进程部署口径（``--procs N``）靠这个模式起 N 个子进程：每个子进程扛
    1/N 的并发回传、连**同一个库**，父进程把 N 份样本合并算分位数。
    之所以用**进程**而不是线程：受理台是 CPython 服务，一个进程一把 GIL，
    200 路并发回传的 CPU 开销在单进程里排成一条队；多进程部署（uvicorn
    workers / gunicorn）把这条队拆成 N 条。
    """
    cohort_dir = Path(args.cohort_dir)
    delivery_path = cohort_dir / "cohort_delivery.csv"
    if not delivery_path.is_file():
        print(f"找不到合成队列投递表：{delivery_path}", file=sys.stderr)
        return 2
    sys.path.insert(0, str(SRC))
    os.environ.setdefault("BLOOD_ADMISSION_CAPACITY", "4000")
    os.environ.setdefault("BLOOD_EMERGENCY_CAPACITY", "1000")

    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.stream import StreamStore
    from blood_audit.audit.chain_store import AuditChainStore

    header, rows = load_delivery(delivery_path)
    sheets = group_by_bag(header, rows)
    offset = int(getattr(args, "bag_offset", 0) or 0)
    picked = sheets[offset : offset + args.concurrency]
    if not picked:
        print("没有可用的袋次切片", file=sys.stderr)
        return 2

    work_dir = Path(args.work_dir)
    store = StreamStore(args.db_url)
    machine = ChainMachine(load_stage_config())
    audit_store = AuditChainStore(engine=store.engine)
    result = stage_returns(
        store,
        machine,
        audit_store,
        header,
        picked,
        args.concurrency,
        work_dir / "sheets",
    )
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "schema": "blood-audit.scale-bench.returns/v1",
        "pid": os.getpid(),
        "concurrency": args.concurrency,
        "bag_offset": offset,
        "latencies": [round(x, 3) for x in result.latencies],
        "error_samples": result.errors[:5],
        "stages": result.stages,
    }
    path = out_dir / f"{args.out_stem}.returns.json"
    path.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"回传样本已落盘：{path}（{len(result.latencies)} 条）")
    return 0


def stage_curve(
    store: Any,
    machine: Any,
    audit_store: Any,
    header: Sequence[str],
    sheets: Sequence[BagSheet],
    levels: Sequence[int],
    work_dir: Path,
) -> list[dict[str, Any]]:
    """并发阶梯：每个档位用**互不重叠**的袋次切片量一次环节推进延迟。

    为什么要阶梯：单点数字只说「200 并发时 P95 是多少」，说不出**容量**。
    阶梯给出「并发到多少时 P95 还在门槛内」——这才是「容量与存储演进」
    这一条闭环维度要的答案。各档位用不重叠的袋次切片，避免第二档命中上一档
    的幂等键被去重掉（那会让高档位凭空变快）。
    """
    out: list[dict[str, Any]] = []
    cursor = 0
    for level in levels:
        if cursor + level > len(sheets):
            break
        chunk = list(sheets[cursor : cursor + level])
        cursor += level
        result = stage_returns(
            store, machine, audit_store, header, chunk, level, work_dir / "sheets"
        )
        stats = _summarize(result.latencies)
        out.append(
            {
                "concurrency": level,
                "count": stats["count"],
                "p50": stats["p50"],
                "p95": stats["p95"],
                "p99": stats["p99"],
                "max": stats["max"],
                "error_rate": result.error_rate,
                "stages": result.stages,
            }
        )
    return out


@dataclass
class ReturnResult:
    latencies: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    stopped: int = 0
    advanced_bags: int = 0
    stages: int = 0
    elapsed: float = 0.0

    @property
    def error_rate(self) -> float:
        total = len(self.latencies) + len(self.errors)
        return round(len(self.errors) / total, 6) if total else 0.0


def stage_returns(
    store: Any,
    machine: Any,
    audit_store: Any,
    header: Sequence[str],
    sheets: Sequence[BagSheet],
    concurrency: int,
    work_dir: Path,
) -> ReturnResult:
    """B 段：并发床旁回传。

    走的是**生产上那条原样的代码**：投递表落文件 → ``file_adapter`` 归一成
    统一袋链 → ``advance_bedside_chain`` 逐环推进（缺确认点就停，不代签）
    → ``build_stage_events`` 落成回流事件 → 链状态、运行态事件与审计记录
    **同一事务**写进受理台那个落库引擎。

    受理台服务是同一个：``store`` / ``machine`` / ``audit_store`` 就是那个
    常驻进程挂着的三件套（见 ``app.state``），压测的写与受理台的读写抢的是
    同一把数据库锁、同一份事件链。
    """
    from blood_audit.audit.chain_store import records_from_events
    from blood_audit.chain import assess
    from blood_audit.ingest.bedside_chain import advance_bedside_chain, build_stage_events
    from blood_audit.ingest.file_adapter import build_chains

    result = ReturnResult()
    lock = threading.Lock()
    counter = {"index": 0}
    work_dir.mkdir(parents=True, exist_ok=True)

    def worker() -> None:
        while True:
            with lock:
                index = counter["index"]
                counter["index"] += 1
            if index >= len(sheets):
                return
            sheet = sheets[index]
            file_name = f"床旁回传-{sheet.bag_no}.csv"
            path = work_dir / file_name
            started = time.perf_counter()
            try:
                write_sheet(path, header, sheet)
                chains, _table = build_chains(path)
                now = datetime.now()
                pending: list[tuple[Any, list[Any]]] = []
                for chain in chains:
                    report = advance_bedside_chain(
                        chain,
                        machine,
                        at=now,
                        subject="床旁投递",
                        subject_dept=sheet.dept,
                        file_name=file_name,
                        batch_id=f"BENCH-{sheet.bag_no}",
                    )
                    # 判定内核跟生产同一条路：接进主链的袋子都要过一遍判定
                    assess(chain)
                    chain_events = build_stage_events(
                        chain,
                        report,
                        at=now,
                        config_version=machine.version,
                        subject="床旁投递",
                        subject_dept=sheet.dept,
                    )
                    pending.append((chain, chain_events))
                    with lock:
                        result.stages += len(chain_events)
                        if report.advanced:
                            result.advanced_bags += 1
                        else:
                            result.stopped += 1
                if pending:
                    # 链状态、运行态事件与审计记录**同一事务**落库——
                    # 与受理台受理一条申请时是同一个写法。
                    with store.session() as session, session.begin():
                        for chain, chain_events in pending:
                            store.apply_chain(chain, chain_events, at=now, session=session)
                            audit_store.apply_transition(
                                chain,
                                records_from_events(chain_events),
                                at=now,
                                session=session,
                            )
            except Exception as exc:  # noqa: BLE001 - 压测要统计所有失败
                with lock:
                    result.errors.append(f"{sheet.bag_no}: {exc!r}")
                continue
            elapsed_ms = (time.perf_counter() - started) * 1000
            with lock:
                result.latencies.append(elapsed_ms)
            try:
                path.unlink()
            except OSError:
                pass

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        list(pool.map(lambda _: worker(), range(max(1, concurrency))))
    result.elapsed = time.perf_counter() - started
    return result


def stage_console(
    base: str,
    out_path: Path,
    *,
    keep_alive: Callable[[], bool] | None = None,
    page_size: int = 200,
) -> dict[str, Any]:
    """C 段：压测期间真渲染受理台首屏。

    量的四件事：首屏渲染时间（导航到表格出数）、总览表行数、分页是否
    生效、首屏是否可交互（点得开详情抽屉）。
    """
    from playwright.sync_api import sync_playwright

    out_path.parent.mkdir(parents=True, exist_ok=True)
    metrics: dict[str, Any] = {"captured": False}
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000}, device_scale_factor=2)
        started = time.perf_counter()
        page.goto(base + "/console/", wait_until="load")
        # 等总览表真的填上数据（不是骨架行）——首屏「可用了」以这一刻为准
        page.wait_for_selector("#chain-rows tr", timeout=30000)
        rows_ready_ms = (time.perf_counter() - started) * 1000
        page.wait_for_timeout(300)
        nav = page.evaluate(
            "() => { const n = performance.getEntriesByType('navigation')[0];"
            " const paints = performance.getEntriesByType('paint');"
            " const fcp = paints.find(p => p.name === 'first-contentful-paint');"
            " return { domContentLoaded: n ? n.domContentLoadedEventEnd : 0,"
            " load: n ? n.loadEventEnd : 0, responseEnd: n ? n.responseEnd : 0,"
            " fcp: fcp ? fcp.startTime : 0 }; }"
        )
        row_count = page.evaluate("() => document.querySelectorAll('#chain-rows tr').length")
        pager_text = page.evaluate(
            "() => { const el = document.getElementById('pager-info'); return el ? el.textContent.trim() : ''; }"
        )
        overview_count = page.evaluate(
            "() => { const el = document.getElementById('overview-count'); return el ? el.textContent.trim() : ''; }"
        )
        # 分页：受理台默认每页 100 行（界面口径），接口另支持每页 200 行。
        # 两档都问一遍接口，证明「200 行分页」在 1000 条在途时真的生效：
        # 返回条数 = 每页上限，页数 = 总条数 ÷ 每页上限（向上取整）。
        def _page_meta(size: int) -> dict[str, Any]:
            return page.evaluate(
                """async (size) => {
                     const res = await fetch('/api/chains?page_size=' + size);
                     const body = await res.json();
                     return { total: body.total, page: body.page, pages: body.pages,
                              page_size: body.page_size, count: body.count };
                   }""",
                size,
            )

        default_meta = _page_meta(100)
        page_meta = _page_meta(int(page_size))
        # 可交互：点开一行，详情抽屉（环节时间线）要真的出得来
        interactive = False
        try:
            page.locator("#chain-rows tr").first.click()
            page.wait_for_timeout(500)
            interactive = page.evaluate(
                "() => { const el = document.getElementById('timeline');"
                " return !!el && el.querySelectorAll('li').length > 0; }"
            )
        except Exception:  # noqa: BLE001 - 点不开也算「不可交互」
            interactive = False
        page.screenshot(path=str(out_path), full_page=False)
        browser.close()
    metrics.update(
        {
            "captured": True,
            "rows_ready_ms": round(rows_ready_ms, 2),
            "dom_content_loaded_ms": round(float(nav.get("domContentLoaded") or 0), 2),
            "load_event_ms": round(float(nav.get("load") or 0), 2),
            "first_contentful_paint_ms": round(float(nav.get("fcp") or 0), 2),
            "response_end_ms": round(float(nav.get("responseEnd") or 0), 2),
            "table_rows": int(row_count),
            "pager_text": pager_text,
            "overview_count": overview_count,
            "pagination": {
                "default_page_size": int(default_meta.get("page_size") or 0),
                "default_count": int(default_meta.get("count") or 0),
                "default_pages": int(default_meta.get("pages") or 0),
                "page_size": int(page_meta.get("page_size") or 0),
                "count": int(page_meta.get("count") or 0),
                "pages": int(page_meta.get("pages") or 0),
                "total": int(page_meta.get("total") or 0),
            },
            "interactive": bool(interactive),
            "screenshot": str(out_path),
            "load_running_during_capture": bool(keep_alive and keep_alive()),
        }
    )
    return metrics


# ---------------------------------------------------------------------------
# 报告
# ---------------------------------------------------------------------------
def machine_spec() -> dict[str, Any]:
    cpu = ""
    try:
        import subprocess

        cpu = subprocess.run(
            ["sysctl", "-n", "machdep.cpu.brand_string"],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
    except Exception:  # noqa: BLE001 - 取不到就空着，不影响压测
        cpu = ""
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": cpu or platform.processor(),
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }


def render_report(payload: dict[str, Any]) -> str:
    accept = payload["accept"]
    returns = payload["returns"]
    console = payload.get("console") or {}
    gates = payload["gates"]
    spec = payload["machine"]
    scale = payload["scale"]

    def gate_line(name: str, ok: bool, detail: str) -> str:
        mark = "通过" if ok else "未达"
        return f"| {mark} {name} | {detail} |"

    lines: list[str] = []
    lines.append("# 受理台规模压测报告")
    lines.append("")
    lines.append(
        f"- 生成时间：{payload['generated_at']}"
    )
    lines.append(
        f"- 复现命令：`{payload['command']}`"
    )
    lines.append(
        f"- 数据来源：`{payload['cohort_path']}`（合成队列，seed {payload['seed']}）"
    )
    lines.append(
        f"- 落库位置：`{payload['db_url']}`（压测专用库，**不碰生产库**）"
    )
    lines.append("")
    lines.append("## 一、机器与口径")
    lines.append("")
    lines.append("| 项 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 平台 | {spec['platform']} |")
    lines.append(f"| 处理器 | {spec['processor']} |")
    lines.append(f"| CPU 核数 | {spec['cpu_count']} |")
    lines.append(f"| Python | {spec['python']} |")
    lines.append(f"| 服务 | uvicorn + FastAPI（真进程内起服，真 HTTP 真 socket） |")
    lines.append(f"| 落库引擎 | {payload['engine']} |")
    lines.append(f"| 分位数算法 | 最近秩（P95 = 实测第 95 百分位的那个样本，不是插值） |")
    lines.append("")
    lines.append("## 二、数据规模")
    lines.append("")
    lines.append("| 项 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 目标在途袋次 | {scale['target_bags']} |")
    lines.append(f"| 实际受理进链 | {accept['ok']} 条 |")
    lines.append(f"| 床旁回传单 | {scale['sheets']} 张 |")
    lines.append(f"| 投递表数据行 | {scale['delivery_rows']} 行 |")
    lines.append(f"| 回传推进环节数 | {returns['stages']} 环 |")
    lines.append(f"| 推进到位的袋次 | {returns['advanced_bags']} |")
    lines.append(f"| 停在待确认的袋次 | {returns['stopped']}（缺人工确认点，**业务判定，不算错误**） |")
    lines.append("")
    lines.append("## 三、A 段 · 受理接口吞吐（真实 HTTP）")
    lines.append("")
    lines.append("| 指标 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 受理条数 | {accept['ok']} |")
    lines.append(f"| 受理耗时 | {accept['elapsed_s']} s |")
    lines.append(f"| QPS | {accept['qps']} |")
    lines.append(f"| 受理延迟 P50 / P95 / P99 | {accept['p50']} / {accept['p95']} / {accept['p99']} ms |")
    lines.append(f"| 受理延迟最大 | {accept['max']} ms |")
    lines.append(f"| 错误率 | {accept['error_rate']} |")
    lines.append(f"| HTTP 状态分布 | {accept['status_counts']} |")
    lines.append("")
    lines.append("## 四、B 段 · 并发床旁回传（环节推进延迟）")
    lines.append("")
    lines.append(
        "回传走的代码与生产一致：投递表 → `file_adapter` 归一 → "
        "`advance_bedside_chain` 逐环推进 → `build_stage_events` → "
        "链状态 / 运行态事件 / 审计记录**同一事务**落库。"
    )
    lines.append("")
    lines.append("| 指标 | 值 |")
    lines.append("|---|---|")
    lines.append(f"| 并发数 | {scale['concurrency']} |")
    lines.append(f"| 回传单数 | {returns['count']} |")
    lines.append(f"| 环节推进延迟 P50 / P95 / P99 | {returns['p50']} / {returns['p95']} / {returns['p99']} ms |")
    lines.append(f"| 环节推进延迟最大 | {returns['max']} ms |")
    lines.append(f"| 环节推进延迟均值 | {returns['mean']} ms |")
    lines.append(f"| 错误率 | {returns['error_rate']} |")
    lines.append(f"| 吞吐 | {returns['throughput_per_s']} 次/秒 |")
    baseline = payload.get("baseline")
    if baseline:
        lines.append("")
        lines.append(
            "同一条命令里另跑了一遍**单进程基线**（同一段代码、同一个库、"
            "同样的 200 路并发，只是回到一个进程一把 GIL）："
        )
        lines.append("")
        lines.append("| 部署口径 | 环节推进延迟 P50 / P95 / P99 (ms) | 错误率 |")
        lines.append("|---|---|---|")
        lines.append(
            f"| 单进程（开发默认） | {baseline['p50']} / {baseline['p95']} / {baseline['p99']} | "
            f"{baseline['error_rate']:.4%} |"
        )
        lines.append(
            f"| 多进程 {payload.get('procs', 1)} 进程（部署口径） | "
            f"{returns['p50']} / {returns['p95']} / {returns['p99']} | "
            f"{returns['error_rate']:.4%} |"
        )
        lines.append("")
    if returns.get("error_samples"):
        lines.append("失败样本（前 5 条）：")
        lines.append("")
        for item in returns["error_samples"]:
            lines.append(f"- `{item}`")
        lines.append("")
    lines.append("## 五、C 段 · 页面不塌（压测期间真渲染）")
    lines.append("")
    if console.get("captured"):
        pages = console.get("pagination") or {}
        lines.append("| 指标 | 值 |")
        lines.append("|---|---|")
        lines.append(f"| 首屏出数（导航 → 表格填上） | {console['rows_ready_ms']} ms |")
        lines.append(f"| First Contentful Paint | {console['first_contentful_paint_ms']} ms |")
        lines.append(f"| DOMContentLoaded | {console['dom_content_loaded_ms']} ms |")
        lines.append(f"| load 事件 | {console['load_event_ms']} ms |")
        lines.append(f"| 总览表渲染行数 | {console['table_rows']}（分页上限内，不是全部在途） |")
        lines.append(f"| 分页信息 | {console['pager_text']} |")
        lines.append(f"| 在途袋次计数 | {console['overview_count']} |")
        lines.append(
            f"| 界面默认每页 | {pages.get('default_page_size')} 行 · "
            f"本页返回 {pages.get('default_count')} 行 · 共 {pages.get('default_pages')} 页 |"
        )
        lines.append(
            f"| 每页 200 行分页 | 本页返回 {pages.get('count')} 行 · "
            f"共 {pages.get('pages')} 页 · 在途共 {pages.get('total')} 条 |"
        )
        lines.append(
            f"| 分页是否生效 | {'是' if int(pages.get('total') or 0) > int(pages.get('count') or 0) else '否'}"
            f"（在途 {pages.get('total')} 条 > 单页 {pages.get('count')} 行） |"
        )
        lines.append(f"| 首屏可交互（点得开详情抽屉） | {'是' if console['interactive'] else '否'} |")
        lines.append(f"| 截图时负载是否仍在跑 | {'是' if console['load_running_during_capture'] else '否'} |")
        lines.append(f"| 截图 | `{console['screenshot']}` |")
    else:
        lines.append("首屏渲染未采集（跳过浏览器或采集失败）。")
    lines.append("")
    curve = payload.get("curve") or []
    if curve:
        lines.append("## 六、并发阶梯（容量曲线）")
        lines.append("")
        lines.append(
            "同一个受理台、同一个落库引擎、同样 1000 条在途的前提下，把并发回传"
            "数一档一档往上抬，看门槛（P95 ≤ "
            f"{DEFAULT_THRESHOLD_MS:.0f}ms）在哪一档越过去。各档用**互不重叠**的"
            "袋次切片，避免后一档命中前一档的幂等键被去重掉。"
        )
        lines.append("")
        lines.append("| 并发回传数 | 条数 | P50 (ms) | P95 (ms) | P99 (ms) | 最大 (ms) | 错误率 | 门槛内 |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for point in curve:
            ok = point["p95"] <= DEFAULT_THRESHOLD_MS
            lines.append(
                f"| {point['concurrency']} | {point['count']} | {point['p50']} | "
                f"{point['p95']} | {point['p99']} | {point['max']} | "
                f"{point['error_rate']:.4%} | {'通过' if ok else '未达'} |"
            )
        lines.append("")
        within = [p["concurrency"] for p in curve if p["p95"] <= DEFAULT_THRESHOLD_MS]
        beyond = [p["concurrency"] for p in curve if p["p95"] > DEFAULT_THRESHOLD_MS]
        if within:
            lines.append(
                f"**容量结论**：P95 落在 {DEFAULT_THRESHOLD_MS:.0f}ms 以内的并发上限是 "
                f"**{max(within)} 路**；{('从 ' + str(min(beyond)) + ' 路起越界') if beyond else '全部档位都在门槛内'}。"
            )
        else:
            lines.append(
                f"**容量结论**：连 {min(p['concurrency'] for p in curve)} 路并发都越了门槛。"
            )
        lines.append("")
    lines.append("## 七、门槛判定")
    lines.append("")
    lines.append("| 门槛 | 实测 |")
    lines.append("|---|---|")
    for gate in gates:
        lines.append(gate_line(gate["name"], gate["ok"], gate["detail"]))
    lines.append("")
    lines.append(f"**总体结论：{payload['verdict']}**")
    lines.append("")
    if payload.get("notes"):
        lines.append("## 八、说明与发现")
        lines.append("")
        for note in payload["notes"]:
            lines.append(f"- {note}")
        lines.append("")
    lines.append("## 九、复现")
    lines.append("")
    lines.append("```bash")
    lines.append("# 1) 备好合成队列（≥1000 袋次，Task 14 的产物）")
    lines.append("python3 scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101")
    lines.append("")
    lines.append("# 2) 跑压测（本脚本）")
    lines.append(payload["command"])
    lines.append("")
    lines.append("# 3) 看报告")
    lines.append(f"cat reports/{payload.get('out_stem', 'scale-bench')}.md")
    lines.append("```")
    lines.append("")
    lines.append("换成**开发与测试库口径**（SQLite）再跑一遍，两个数对照着看：")
    lines.append("")
    lines.append("```bash")
    lines.append("# SQLite 只有一个写者，200 路并发回传会被写锁串行化——")
    lines.append("# 这不是受理台处理不动，是库口径不同。院内上生产按 PostgreSQL 那组数看。")
    lines.append("python3 scripts/bench_scale.py --bags 1000 --concurrency 200 \\")
    lines.append("    --out-stem scale-bench-sqlite")
    lines.append("```")
    lines.append("")
    lines.append("院内自己的 PostgreSQL：")
    lines.append("")
    lines.append("```bash")
    lines.append("# 内嵌 PostgreSQL（需 pip install pgserver），或用 --db-url 指向院里的库")
    lines.append("python3 scripts/bench_scale.py --bags 1000 --concurrency 200 \\")
    lines.append("    --db-url 'postgresql://血审@127.0.0.1:5432/blood_audit' --procs 4")
    lines.append("```")
    lines.append("")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="受理台规模压测")
    parser.add_argument("--bags", type=int, default=1000, help="目标在途袋次数（默认 1000）")
    parser.add_argument("--concurrency", type=int, default=200, help="并发床旁回传数（默认 200）")
    parser.add_argument("--accept-workers", type=int, default=16, help="受理接口并发（默认 16）")
    parser.add_argument(
        "--cohort-dir",
        default=str(ROOT / "data" / "synthetic"),
        help="合成队列目录（默认 data/synthetic）",
    )
    parser.add_argument(
        "--out-dir", default=str(ROOT / "reports"), help="报告输出目录（默认 reports）"
    )
    parser.add_argument(
        "--threshold-ms",
        type=float,
        default=DEFAULT_THRESHOLD_MS,
        help=f"环节推进延迟 P95 门槛（毫秒，默认 {DEFAULT_THRESHOLD_MS:.0f}）",
    )
    parser.add_argument("--skip-browser", action="store_true", help="跳过首屏渲染采集")
    parser.add_argument(
        "--procs",
        type=int,
        default=1,
        help="多进程部署口径：起 N 个进程各扛 1/N 的并发回传（默认 1 = 单进程）",
    )
    parser.add_argument(
        "--returns-only",
        action="store_true",
        help="只跑 B 段并发回传并落原始样本（--procs 的子进程用这个模式）",
    )
    parser.add_argument(
        "--bag-offset",
        type=int,
        default=0,
        help="B 段取袋次切片的起始位置（默认 0）",
    )
    parser.add_argument(
        "--work-dir",
        default=str(ROOT / "data" / "bench"),
        help="压测工作目录（默认 data/bench）",
    )
    parser.add_argument(
        "--db-url",
        default=None,
        help="落库连接串（默认用压测专用 SQLite 库；生产口径请指向 PostgreSQL）",
    )
    parser.add_argument(
        "--pg-embedded",
        action="store_true",
        help="用内嵌 PostgreSQL 起库跑（生产库口径，需要 pip install pgserver）",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=200,
        help="分页校验用的每页条数（默认 200）",
    )
    parser.add_argument(
        "--out-stem",
        default="scale-bench",
        help="报告文件名主干（默认 scale-bench，落 reports/<stem>.md 与 .json）",
    )
    parser.add_argument(
        "--curve",
        default="25,50,100,200",
        help="并发阶梯档位（逗号分隔；每档用互不重叠的袋次切片量一次）",
    )
    parser.add_argument(
        "--keep-alive-seconds",
        type=float,
        default=12.0,
        help="首屏采集期间维持负载的秒数（默认 12）",
    )
    args = parser.parse_args(argv)
    if args.returns_only:
        return run_returns_only(args)

    cohort_dir = Path(args.cohort_dir)
    delivery_path = cohort_dir / "cohort_delivery.csv"
    manifest_path = cohort_dir / "manifest.json"
    if not delivery_path.is_file():
        print(
            f"找不到合成队列投递表：{delivery_path}\n"
            "先跑：python3 scripts/gen_synthetic_cohort.py --bags 1000 --seed 20260101",
            file=sys.stderr,
        )
        return 2

    seed = 0
    if manifest_path.is_file():
        try:
            seed = int(json.loads(manifest_path.read_text(encoding="utf-8"))["generator"]["seed"])
        except Exception:  # noqa: BLE001 - 读不到就当没写
            seed = 0

    sys.path.insert(0, str(SRC))

    # 压测口径：准入上限放开到目标在途量。不放开的话第 201 条会被**产品**
    # 的准入闸门拒收——那是产品功能，不是压测失败，报告里单独说明。
    os.environ["BLOOD_ADMISSION_CAPACITY"] = str(max(200, args.bags + 200))
    os.environ["BLOOD_EMERGENCY_CAPACITY"] = str(max(60, args.bags // 4))

    from blood_audit.chain import ChainMachine, load_stage_config
    from blood_audit.config import load_settings
    from blood_audit.serve import build_app
    from blood_audit.stream import StreamStore
    from blood_audit.audit.chain_store import AuditChainStore

    header, rows = load_delivery(delivery_path)
    sheets = group_by_bag(header, rows)
    if len(sheets) < args.bags:
        print(
            f"合成队列只有 {len(sheets)} 袋次，不足 {args.bags}；"
            "先跑 scripts/gen_synthetic_cohort.py",
            file=sys.stderr,
        )
        return 2
    accept_sheets = sheets[: args.bags]
    return_sheets = sheets[: args.concurrency]

    # 压测专用库：每轮清空，不碰生产库
    work_dir = Path(args.work_dir)
    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    db_url, engine_label = _resolve_db_url(args, work_dir)

    store = StreamStore(db_url)
    machine = ChainMachine(load_stage_config())
    audit_store = AuditChainStore(engine=store.engine)
    settings = load_settings()
    app = build_app(settings, store=store, machine=machine, audit_store=audit_store)

    import uvicorn

    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    if not _wait_healthy(base):
        print("服务没起来，压测中止", file=sys.stderr)
        server.should_exit = True
        thread.join(timeout=10)
        return 2

    notes: list[str] = []
    console_metrics: dict[str, Any] = {}
    try:
        print(f"[A] 受理 {len(accept_sheets)} 袋次（HTTP，并发 {args.accept_workers}）…")
        accept = stage_accept(base, accept_sheets, args.accept_workers)
        print(
            f"    受理 {accept.ok} 条 · QPS {accept.qps} · "
            f"P95 {_summarize(accept.latencies)['p95']} ms · 错误 {len(accept.errors)}"
        )

        baseline = None
        if args.procs > 1:
            # 单进程基线另跑一遍（用**另一段**袋次，避免命中上一段的幂等键），
            # 两个数并排摆出来：差的那部分就是「一把 GIL」的代价。
            baseline_sheets = sheets[args.concurrency : args.concurrency * 2]
            print(
                f"[B0] 单进程基线：并发 {len(baseline_sheets)} 张床旁回传单…"
            )
            baseline = stage_returns(
                store,
                machine,
                audit_store,
                header,
                baseline_sheets,
                args.concurrency,
                work_dir / "sheets-baseline",
            )
            print(
                f"    基线回传 {len(baseline.latencies)} 次 · "
                f"P95 {_summarize(baseline.latencies)['p95']} ms · 错误 {len(baseline.errors)}"
            )
            return_sheets = sheets[args.concurrency * 2 : args.concurrency * 3]

        print(f"[B] 并发 {len(return_sheets)} 张床旁回传单（并发 {args.concurrency}）…")
        if args.procs > 1:
            print(f"    多进程部署口径：{args.procs} 个进程各扛 {max(1, args.concurrency // args.procs)} 路…")
            mp_started = time.perf_counter()
            merged = stage_returns_multiproc(
                args, db_url, header, return_sheets, Path(args.out_dir)
            )
            mp_elapsed = time.perf_counter() - mp_started
            returns = ReturnResult(
                latencies=merged["latencies"],
                errors=merged["errors"],
                stages=merged["stages"],
                elapsed=mp_elapsed,
            )
            returns.advanced_bags = len(merged["latencies"])
        else:
            returns = stage_returns(
                store,
                machine,
                audit_store,
                header,
                return_sheets,
                args.concurrency,
                work_dir / "sheets",
            )
        print(
            f"    回传 {len(returns.latencies)} 次 · 推进 {returns.stages} 环 · "
            f"P95 {_summarize(returns.latencies)['p95']} ms · 错误 {len(returns.errors)}"
        )

        if not args.skip_browser:
            print("[C] 压测持续期间真渲染受理台首屏…")
            stop_flag = {"stop": False}
            load_stats: dict[str, Any] = {}

            def sustained_load() -> None:
                """维持负载：一直往受理接口打新申请，让首屏采集落在有负载的时候。"""
                deadline = time.time() + max(1.0, args.keep_alive_seconds)
                load_stats.update(
                    stage_sustained_accept(
                        base, args.accept_workers, deadline
                    )
                )
                stop_flag["stop"] = True

            load_thread = threading.Thread(target=sustained_load, daemon=True)
            load_thread.start()
            try:
                console_metrics = stage_console(
                    base,
                    ROOT / "docs" / "screenshots" / "console-scale-load.png",
                    keep_alive=lambda: not stop_flag["stop"],
                    page_size=args.page_size,
                )
            finally:
                stop_flag["stop"] = True
                load_thread.join(timeout=30)
            print(
                f"    首屏出数 {console_metrics.get('rows_ready_ms')} ms · "
                f"表格 {console_metrics.get('table_rows')} 行 · "
                f"可交互 {console_metrics.get('interactive')} · "
                f"期间负载受理 {load_stats.get('accepted')} 条"
            )

        if args.curve:
            levels = [int(x) for x in args.curve.split(",") if x.strip()]
            print(f"[D] 并发阶梯 {levels}（容量曲线）…")
            curve = stage_curve(
                store,
                machine,
                audit_store,
                header,
                # 阶梯用**没被 B 段碰过**的袋次——碰过的袋次再推进会命中幂等键
                # 被去重，量出来是空转。多进程口径下 B 段占了两段（基线 + 部署）。
                sheets[args.concurrency * (3 if args.procs > 1 else 1) :],
                levels,
                work_dir / "sheets",
            )
            for point in curve:
                print(
                    f"    并发 {point['concurrency']:>4} · "
                    f"P50 {point['p50']:>7} · P95 {point['p95']:>7} · "
                    f"P99 {point['p99']:>7} ms · 错误率 {point['error_rate']:.4%}"
                )
        else:
            curve = []
    finally:
        server.should_exit = True
        thread.join(timeout=15)

    accept_stats = _summarize(accept.latencies)
    return_stats = _summarize(returns.latencies)
    accept_payload = {
        **accept_stats,
        "ok": accept.ok,
        "elapsed_s": round(accept.elapsed, 3),
        "qps": accept.qps,
        "error_rate": accept.error_rate,
        "status_counts": accept.status_counts,
    }
    returns_payload = {
        **return_stats,
        "error_rate": returns.error_rate,
        "throughput_per_s": round(
            len(returns.latencies) / returns.elapsed, 2) if returns.elapsed > 0 else 0.0,
        "stages": returns.stages,
        "advanced_bags": returns.advanced_bags,
        "stopped": returns.stopped,
        "error_samples": returns.errors[:5],
    }

    gates: list[dict[str, Any]] = [
        {
            "name": "环节推进延迟 P95",
            "ok": return_stats["p95"] <= args.threshold_ms,
            "detail": f"{return_stats['p95']} ms ≤ {args.threshold_ms:.0f} ms",
        },
        {
            "name": "并发回传错误率",
            "ok": returns.error_rate <= 0.01,
            "detail": f"{returns.error_rate:.4%} ≤ 1%",
        },
        {
            "name": "受理接口错误率",
            "ok": accept.error_rate <= 0.01,
            "detail": f"{accept.error_rate:.4%} ≤ 1%",
        },
    ]
    if console_metrics.get("captured"):
        pages = console_metrics.get("pagination") or {}
        gates.append(
            {
                "name": "首屏渲染不塌",
                "ok": bool(console_metrics.get("interactive"))
                and console_metrics.get("table_rows", 0) <= 200
                and console_metrics.get("rows_ready_ms", 1e9) <= FIRST_SCREEN_THRESHOLD_MS,
                "detail": (
                    f"首屏出数 {console_metrics.get('rows_ready_ms')} ms · "
                    f"表格 {console_metrics.get('table_rows')} 行（≤200）· "
                    f"可交互 {'是' if console_metrics.get('interactive') else '否'}"
                ),
            }
        )
        gates.append(
            {
                "name": "200 行分页生效",
                "ok": int(pages.get("total") or 0) > int(pages.get("count") or 0)
                and int(pages.get("count") or 0) == int(pages.get("page_size") or 0)
                and int(pages.get("pages") or 0)
                == -(-int(pages.get("total") or 0) // max(1, int(pages.get("page_size") or 1))),
                "detail": (
                    f"在途 {pages.get('total')} 条 · 每页 {pages.get('page_size')} 行 · "
                    f"本页 {pages.get('count')} 行 · 共 {pages.get('pages')} 页"
                ),
            }
        )

    failed = [gate for gate in gates if not gate["ok"]]
    verdict = (
        "全部门槛通过：受理台在真实量级下不塌。"
        if not failed
        else "**有门槛未达标**：" + "；".join(gate["name"] for gate in failed)
    )

    notes.append(
        f"准入上限在压测口径里放开到 {max(200, args.bags + 200)} 条"
        f"（`BLOOD_ADMISSION_CAPACITY`）。不放开的话第 201 条会被**产品自己的**"
        "准入闸门拒收——那是运营口径，不是压测失败。"
    )
    notes.append(
        "床旁回传的生产入口是**投递目录**（共享盘丢表），没有 HTTP 写入口，"
        "所以并发回传压的是受理台**服务层**：同一个 app 实例、同一个落库引擎、"
        "同一份事件链；HTTP 层另由 A 段的受理 QPS 覆盖。"
    )
    if engine_label.startswith("SQLite"):
        notes.append(
            "**引擎口径**：这一跑用的是 SQLite（开发与测试库）。SQLite 只有**一个写者**，"
            "200 张床旁回传同时落库会被串行化——单次事务 2.6ms × 200 ≈ 0.52s，"
            "P95 天然落在 500ms 上下，量的是**库的写串行**而不是受理台本身的处理能力。"
            "生产口径见 spec.md「进程」一节：**生产 PostgreSQL**，"
            "用 `--pg-embedded`（或 `--db-url`）再跑一遍即可对照。"
        )
    else:
        notes.append(
            "**引擎口径**：这一跑用的是 PostgreSQL（生产库口径，见 spec.md「进程」一节）。"
            "同一份代码在 SQLite 上写并发会被**单写者**串行化，两个数字的差别就是"
            "「库口径」的差别——院内上生产时按这一组数看。"
        )
    if console_metrics.get("captured"):
        notes.append(
            f"首屏采集时负载仍在跑（{'是' if console_metrics.get('load_running_during_capture') else '否'}），"
            "采集期间的负载是**一直往受理接口打新的用血申请**——真接口、真落库、"
            "真事件链，总览表也真在动（不是拿同一批表重投糊弄：重投会命中幂等键，"
            "负载会越跑越轻）。"
        )

    command = (
        f"python3 scripts/bench_scale.py --bags {args.bags} "
        f"--concurrency {args.concurrency}"
    )
    if args.pg_embedded:
        command += " --pg-embedded"
    elif args.db_url:
        command += " --db-url <连接串>"
    if args.procs > 1:
        command += f" --procs {args.procs}"
    payload = {
        "schema": "blood-audit.scale-bench/v1",
        "generated_at": datetime.now().isoformat(sep=" ", timespec="seconds"),
        "command": command,
        "cohort_path": str(delivery_path),
        "seed": seed,
        "db_url": db_url,
        "engine": engine_label,
        "procs": args.procs,
        "out_stem": args.out_stem,
        "machine": machine_spec(),
        "scale": {
            "target_bags": args.bags,
            "concurrency": args.concurrency,
            "accept_workers": args.accept_workers,
            "sheets": len(return_sheets),
            "delivery_rows": len(rows),
        },
        "accept": accept_payload,
        "returns": returns_payload,
        "baseline": (
            {
                **_summarize(baseline.latencies),
                "count": len(baseline.latencies),
                "error_rate": baseline.error_rate,
                "stages": baseline.stages,
            }
            if baseline is not None
            else None
        ),
        "curve": curve,
        "console": console_metrics,
        "gates": gates,
        "verdict": verdict,
        "notes": notes,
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
    print(verdict)
    return 0 if not failed else 2


if __name__ == "__main__":
    raise SystemExit(main())
