"""运维通道：一条命令把一张床旁投递表跑成可核对的产物。

    python -m blood_audit.cli replay --input tests/fixtures/bedside_delivery_dirty.csv
    python -m blood_audit.cli fieldcheck --input tests/fixtures/bedside_delivery_dirty.csv

产物：
* ``out/verdicts.csv`` —— 一行一条判定（袋号 / 结论 / 环节 / 原文锚点 / 来源行号）
* ``out/chain.json`` —— 归一后的袋链（含受理期问题清单），供界面与导出物复用
* ``out/fieldcheck.csv`` —— 字段级诊断（哪一袋、哪一环、哪一栏、缺什么、实得什么）

CLI 只作运维与排障通道：现场日常是**常驻受理台 + 浏览器页**，输血科把床旁表丢进
投递目录即可；本命令用于回放历史表、排障与回归。
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from .chain import assess
from .chain.adjudication import AdjudicationError
from .chain.config_registry import load_stage_registry
from .chain.machine import ChainTransitionError
from .config import check_report_text, load_settings, self_check
from .errors import IngestError
from .ingest import build_chains
from .stream.events import arbitration_resolved_event
from .wiring import _append_chain_event

__all__ = [
    "adjudicate",
    "arbitration",
    "duty_roster",
    "stage_config",
    "export_print",
    "export_records",
    "fieldcheck",
    "fhir_pull",
    "inbox_poll",
    "main",
    "reconcile",
    "replay",
    "replay_writeback",
    "sql_drift",
]

VERDICT_COLUMNS = ["bag_no", "verdict", "stage", "basis_anchor", "source_row"]
REFUSAL_COLUMNS = [
    "bag_no",
    "reason_class",
    "code",
    "reason",
    "rule_id",
    "field_path",
    "source_anchor",
]
FIELDCHECK_COLUMNS = [
    "bag_no",
    "stage",
    "field",
    "label",
    "code",
    "severity",
    "field_path",
    "expected",
    "value",
    "source",
    "message",
]


def replay(input_path: Path, out_dir: Path) -> dict[str, Any]:
    """回放一张投递表：归一 → 判定 → 落产物，返回运行摘要。"""
    chains, table = build_chains(input_path)

    verdicts = []
    refusals = []
    for chain in chains:
        assessment = assess(chain)
        if assessment.verdict is not None:
            verdicts.append(assessment.verdict)
        if assessment.refusal is not None:
            refusals.append((chain.bag_no, assessment.refusal))

    out_dir.mkdir(parents=True, exist_ok=True)
    verdicts_path = out_dir / "verdicts.csv"
    refusals_path = out_dir / "refusals.csv"
    chain_path = out_dir / "chain.json"

    with verdicts_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=VERDICT_COLUMNS)
        writer.writeheader()
        for verdict in verdicts:
            writer.writerow(
                {
                    "bag_no": verdict.bag_no,
                    "verdict": verdict.verdict,
                    "stage": verdict.stage,
                    "basis_anchor": verdict.basis_anchor,
                    "source_row": verdict.source_row,
                }
            )

    with refusals_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=REFUSAL_COLUMNS)
        writer.writeheader()
        for bag_no, refusal in refusals:
            writer.writerow(
                {
                    "bag_no": bag_no,
                    "reason_class": refusal.reason_class,
                    "code": refusal.code,
                    "reason": refusal.reason,
                    "rule_id": refusal.rule_id,
                    "field_path": refusal.field_path,
                    "source_anchor": refusal.source_anchor,
                }
            )

    issue_count = sum(len(chain.issues) for chain in chains)
    summary: dict[str, Any] = {
        "source": str(input_path),
        "encoding": table.encoding,
        "table_title": table.title,
        "header_lines": table.header_lines,
        "columns": table.fields,
        "groups": table.groups,
        "missing_columns": table.missing_columns,
        "bags": len(chains),
        "verdicts": len(verdicts),
        "refusals": len(refusals),
        "issues": issue_count,
        "verdicts_path": str(verdicts_path),
        "refusals_path": str(refusals_path),
        "chain_path": str(chain_path),
    }

    chain_path.write_text(
        json.dumps(
            {
                "summary": summary,
                "chains": [chain.to_dict() for chain in chains],
                "verdicts": [verdict.to_row() for verdict in verdicts],
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    return summary


def fieldcheck(input_path: Path, out_dir: Path) -> dict[str, Any]:
    """字段级体检：查一张投递表**哪一袋、哪一环、哪一栏**不对。

    输血科拿到一张回传单，最常问的一句话是「这张表哪里不对」。这个子命令就是
    回答它：按**环节**归集列出缺口（不逐字段刷屏），每条都带字段路径、期望
    形态、实得值与来源坐标（投递表第几行、哪一栏）。
    """
    from .ingest.fieldcheck import validate_chain
    from .ingest.file_adapter import source_layout

    chains, table = build_chains(input_path)
    layout = source_layout(table)
    reports = [validate_chain(chain, layout=layout) for chain in chains]

    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "fieldcheck.csv"
    with report_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDCHECK_COLUMNS)
        writer.writeheader()
        for report in reports:
            for gap in report.gaps:
                row = gap.to_dict()
                writer.writerow(
                    {
                        "bag_no": report.bag_no,
                        "stage": row["stage"],
                        "field": row["field"],
                        "label": row["label"],
                        "code": row["code"],
                        "severity": row["severity"],
                        "field_path": row["field_path"],
                        "expected": row["expected"],
                        "value": row["value"],
                        "source": row["source"],
                        "message": row["message"],
                    }
                )

    stage_lines: list[str] = []
    absent: list[str] = []
    seen_absent: set[str] = set()
    for report in reports:
        for stage_gap in report.stage_gaps:
            for gap in stage_gap.gaps:
                if gap.code == "E_FIELD_COLUMN_ABSENT" and gap.label not in seen_absent:
                    seen_absent.add(gap.label)
                    absent.append(gap.label)
            if not stage_gap.blocking:
                continue
            stage_lines.append(f"  ！ {report.bag_no} · {stage_gap.message}")

    return {
        "source": str(input_path),
        "bags": len(chains),
        "stage_gaps": sum(len(report.stage_gaps) for report in reports),
        "field_gaps": sum(len(report.gaps) for report in reports),
        "blocking_bags": sum(1 for report in reports if report.has_blocking),
        "absent_columns": absent,
        "report_path": str(report_path),
        "lines": stage_lines,
    }


def fhir_pull(
    resource_types: list[str] | None,
    out_dir: Path,
    *,
    replay: bool = False,
    db_url: str = "",
) -> dict[str, Any]:
    """从院内 FHIR 服务器拉一轮增量，返回运行摘要。

    凭据从环境变量读（``FHIR_BASE_URL`` / ``FHIR_CLIENT_TOKEN``），源码里不留
    硬编码；没配地址就直接报错退出，不静默跳过。
    """
    from .ingest.fhir_adapter import FhirAdapter, FhirConfig
    from .ingest.fhir_incremental import IncrementalFhirClient
    from .stream.store import StreamStore

    settings = load_settings()
    base_url = settings.get("FHIR_BASE_URL")
    if not base_url:
        raise IngestError(
            "没配院内 FHIR 地址，无法拉取增量",
            code="E_FHIR_UNREACHABLE",
            field_path="config.FHIR_BASE_URL",
            value="",
            expected="院内 FHIR 服务器地址（信息科接口岗）",
            target_type="fhir_server",
            source="环境变量 FHIR_BASE_URL",
        )

    adapter = FhirAdapter(
        FhirConfig(base_url=base_url, token=settings.get("FHIR_CLIENT_TOKEN"))
    )
    store = StreamStore(url=db_url or settings.audit_db_url)
    client = IncrementalFhirClient(adapter, store)
    result = client.replay_failures() if replay else client.pull(resource_types)

    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "fhir-pull.json"
    report_path.write_text(
        json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
    )
    summary = result.to_dict()
    summary["report_path"] = str(report_path)
    return summary


def sql_drift(
    dsn: str,
    out_dir: Path,
    mapping_path: Path | None = None,
) -> dict[str, Any]:
    """查一遍只读视图的列结构与列名映射配置对不对得上。

    院内视图改列名是常态。信息科改完视图想让受理台接着用，先跑这一条：
    缺哪一列、类型变了没、新多了哪一列、该找谁要——一条命令说清。

    只发元数据 ``SELECT``，**不取业务数据、不写库**。
    """
    from .ingest.sql_adapter import SqlAdapter, SqlConfig, load_mapping

    mapping = load_mapping(mapping_path)
    adapter = SqlAdapter(
        SqlConfig(dsn=dsn, mapping_path=mapping_path),
        mapping=mapping,
    )
    reports = adapter.probe_schema(enforce=False)
    payload = {
        "mapping_version": mapping.version,
        "views": [report.to_dict() for report in reports],
        "blocking": sum(len(report.blocking) for report in reports),
        "items": sum(len(report.items) for report in reports),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "sql-drift.json"
    report_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    payload["report_path"] = str(report_path)
    return payload


def inbox_poll(
    inbox_dir: Path,
    out_dir: Path,
    *,
    db_url: str = "",
    advance: bool = True,
    subject: str = "床旁投递",
) -> dict[str, Any]:
    """扫一遍床旁投递目录：收表 → 登记批次 → 归档回执 → 接进主链。

    这是床旁投递通道的**运维入口**。床旁把回传单丢进目录，受理台常驻进程会
    收；本命令用于排障、回归与交接班时的一次性核对。

    产出：

    * ``out/inbox-report.json`` —— 一轮扫描的运行摘要（每个文件什么结论、
      哪些袋接进了链、卡在哪一环）；
    * ``out/inbox-verdicts.csv`` —— 接进主链的袋子按判定内核跑出的判定。
    """
    from .audit.chain_store import AuditChainStore, records_from_events
    from .chain.machine import ChainMachine
    from .ingest.bedside_chain import advance_bedside_chain, build_stage_events
    from .ingest.inbox_watcher import DeliveryBatchLedger, DeliveryInboxWatcher
    from .stream.store import StreamStore

    settings = load_settings()
    store = StreamStore(url=db_url or settings.audit_db_url)
    machine = ChainMachine()
    audit_store = AuditChainStore(engine=store.engine)
    ledger = DeliveryBatchLedger(store.engine)
    now = datetime.now()

    advance_reports: list[Any] = []
    verdicts: list[Any] = []

    def _sink(chains: Any, file_name: str, batch_id: str) -> None:
        """受理成功的袋子接进主链（判定、时限、告警都从这条链上跑）。"""
        for chain in chains:
            report = advance_bedside_chain(
                chain,
                machine,
                at=now,
                subject=subject,
                file_name=file_name,
                batch_id=batch_id,
            )
            advance_reports.append(report)
            assessment = assess(chain)
            if assessment.verdict is not None:
                verdicts.append(assessment.verdict)
            if not advance:
                continue
            events = build_stage_events(
                chain,
                report,
                at=now,
                config_version=machine.version,
                subject=subject,
            )
            with store.session() as session, session.begin():
                store.apply_chain(chain, events, at=now, session=session)
                if events:
                    audit_store.apply_transition(
                        chain,
                        records_from_events(events),
                        at=now,
                        session=session,
                    )

    watcher = DeliveryInboxWatcher(inbox_dir, ledger=ledger, sink=_sink)
    poll = watcher.poll()

    out_dir.mkdir(parents=True, exist_ok=True)
    verdicts_path = out_dir / "inbox-verdicts.csv"
    with verdicts_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=VERDICT_COLUMNS)
        writer.writeheader()
        for verdict in verdicts:
            writer.writerow(
                {
                    "bag_no": verdict.bag_no,
                    "verdict": verdict.verdict,
                    "stage": verdict.stage,
                    "basis_anchor": verdict.basis_anchor,
                    "source_row": verdict.source_row,
                }
            )

    payload = poll.to_dict()
    payload["advanced"] = [item.to_dict() for item in advance_reports]
    payload["verdicts"] = len(verdicts)
    payload["verdicts_path"] = str(verdicts_path)
    payload["in_flight"] = store.chain_count()
    payload["config_version"] = machine.version
    report_path = out_dir / "inbox-report.json"
    report_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    payload["report_path"] = str(report_path)
    return payload


def stage_config(
    *,
    config_path: Path | None = None,
    versions_dir: Path | None = None,
    out_dir: Path = Path("out"),
) -> dict[str, Any]:
    """查环节配置：当前生效哪一版、院里增了哪些环、减了哪些环。

    九环节清单每院不同、也会变。这条命令给信息科一个**能直接答**的口径：
    现在用的是哪一版配置、比制度基线多了哪几环、少了哪几环（少的那几环
    写没写理由、谁批的）。
    """
    registry = load_stage_registry(config_path, versions_dir=versions_dir)
    current = registry.current
    diff = registry.diff()
    payload: dict[str, Any] = {
        "version": current.version,
        "effective_from": current.effective_from,
        "baseline_version": registry.baseline.version if registry.baseline else "",
        "versions": list(registry.versions),
        "stage_count": len(current.stages),
        "stages": [spec.to_dict() for spec in current.stages],
        "added": [
            {
                "seq": spec.seq,
                "stage": spec.stage,
                "origin": spec.origin,
                "basis_status": spec.basis_status,
                "deadline_minutes": spec.deadline_minutes,
            }
            for spec in diff.added
        ],
        "removed": [item.to_dict() for item in diff.removed],
        "changed": [
            {"stage": stage, "change": change} for stage, change in diff.changed
        ],
        "diff": diff.to_dict(),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / "stage-config.json"
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    payload["path"] = str(path)
    return payload


def duty_roster(
    at: datetime,
    *,
    duty_path: Path | None = None,
    dept: str = "",
    role: str = "",
    input_path: Path | None = None,
    out_dir: Path = Path("out"),
) -> dict[str, Any]:
    """查某一时刻谁在当班，并把跨班交接清单列出来。

    值班表是排班，不是故障：交班前后各留 15 分钟交接窗，跨窗时责任方切到
    下一班，在途袋次按环节列成交接清单交给接班的人。
    """
    from .routing.dispatch import load_route_table
    from .routing.duty import (
        PHASE_LABELS,
        apply_handover,
        load_duty_table,
        plan_handover,
    )

    duty = load_duty_table(duty_path)
    routes = load_route_table()

    rows: list[dict[str, Any]] = []
    for (row_dept, row_role) in sorted(duty.groups()):
        if dept and row_dept != dept:
            continue
        if role and row_role != role:
            continue
        resolution = duty.resolve(row_dept, row_role, at)
        payload = resolution.to_dict()
        payload["phase_label"] = PHASE_LABELS.get(resolution.phase, resolution.phase)
        rows.append(payload)

    handovers: list[dict[str, Any]] = []
    items: list[dict[str, Any]] = []
    no_roster: list[dict[str, Any]] = []
    if input_path is not None:
        from .chain.machine import ChainMachine
        from .ingest.bedside_chain import advance_bedside_chain

        chains, _table = build_chains(input_path)
        machine = ChainMachine()
        # 先把袋子接进主链（表能证明哪一环就推到哪一环），再按环节列交接清单
        for chain in chains:
            advance_bedside_chain(
                chain,
                machine,
                at=at,
                subject="床旁投递",
                file_name=input_path.name,
            )
        records = plan_handover(chains, duty, routes, at=at)
        applied = apply_handover(records, chains, at=at)
        handovers = applied
        for record in records:
            for item in record.items:
                items.append(item.to_dict())
        # 科室压根没排班记录的袋次：这些环停在原地标红，等兜底路由接手
        for chain in chains:
            node = chain.stages[-1] if chain.stages else None
            if node is None:
                continue
            rule = routes.by_seq(node.seq)
            dept = rule.resolve_dept(chain)
            if not duty.shifts_for(dept, rule.role):
                no_roster.append(
                    {
                        "bag_no": chain.bag_no,
                        "dept": dept or "（申请科室缺失）",
                        "role": rule.role,
                        "stage": node.stage,
                        "code": "E_DUTY_NO_ON_DUTY",
                    }
                )

    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "duty-roster.json"
    payload = {
        "at": at.isoformat(sep=" "),
        "duty_version": duty.version,
        "handover_window_minutes": duty.handover_window_minutes,
        "roster": rows,
        "handovers": handovers,
        "handover_items": items,
        "no_roster_bags": no_roster,
        "report_path": str(report_path),
    }
    report_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return payload


def _collect_chains(
    *,
    input_path: Path | None = None,
    db_url: str = "",
    include_drill: bool = False,
    at: datetime | None = None,
) -> tuple[list[Any], list[dict[str, Any]], Path | None]:
    """把导出物要的袋次收集齐。

    两条取数路径（导出物共用，别处也要用同一份口径）：

    * ``--input`` —— 从一张床旁投递表回放出来的那批袋次（当场出稿）；
    * ``--db-url`` —— 从受理台落库的链状态里导出（含已闭环的袋次）。

    返回 ``(袋次, 准入拒收清单, 来源文件路径)``。
    """
    from .chain.machine import ChainMachine
    from .ingest.bedside_chain import advance_bedside_chain
    from .stream.store import StreamStore
    from .wiring import rebuild_chain

    moment = at or datetime.now()
    chains: list[Any] = []
    rejections: list[dict[str, Any]] = []
    source_path: Path | None = None

    if input_path is not None:
        source_path = input_path
        built, _table = build_chains(input_path)
        machine = ChainMachine()
        for chain in built:
            advance_bedside_chain(
                chain,
                machine,
                at=moment,
                subject="床旁投递",
                file_name=input_path.name,
            )
        chains = built
    else:
        settings = load_settings()
        store = StreamStore(url=db_url or settings.audit_db_url)
        try:
            snapshots = store.load_chains(
                include_terminal=True, include_drill=include_drill
            )
            chains = [rebuild_chain(snapshot) for snapshot in snapshots]
            # 被拒的申请没进链，但它仍然是这个月的临床用血——医务科问「这条
            # 为什么没进来」时，底稿里要有答案。
            rejections = store.list_admission_rejections(limit=0)
        finally:
            store.close()
    return chains, rejections, source_path


def export_records(
    *,
    input_path: Path | None = None,
    out_path: Path = Path("out/临床用血审核记录.xlsx"),
    db_url: str = "",
    include_drill: bool = False,
    source_label: str = "",
    fhir_base_url: str = "",
    at: datetime | None = None,
) -> dict[str, Any]:
    """导出《临床用血审核记录》xlsx：审核岗交给医务科的月度底稿。

    两条取数路径：

    * ``--input`` —— 从一张床旁投递表回放出来的那批袋次（当场出稿）；
    * ``--db-url`` —— 从受理台落库的链状态里导出（含已闭环的袋次）。

    导出物默认**排除演练袋次**：演练不是真实用血单，不该进审核底稿；要看
    演练现场时显式打开 ``--include-drill``。

    三张表：``临床用血审核记录``（主表，每袋一行）、``环节明细``（每袋九行）、
    ``判定与依据``（每条判定一行）。明细表的每一行都带**来源坐标**，主表袋号
    与明细表来源坐标落真超链接——审核人点得回原始记录。
    """
    from .audit.export import export_audit_records

    moment = at or datetime.now()
    chains, rejections, source_path = _collect_chains(
        input_path=input_path,
        db_url=db_url,
        include_drill=include_drill,
        at=moment,
    )

    summary = export_audit_records(
        chains,
        out_path,
        now=moment,
        source_label=source_label or (input_path.name if input_path else "受理台"),
        source_path=source_path,
        fhir_base_url=fhir_base_url,
        include_drill=include_drill,
        rejections=rejections,
    )
    return summary.to_dict()


def export_print(
    *,
    input_path: Path | None = None,
    out_path: Path = Path("out/临床用血审核记录.html"),
    db_url: str = "",
    include_drill: bool = False,
    source_label: str = "",
    at: datetime | None = None,
) -> dict[str, Any]:
    """导出**可打印 HTML 版**《临床用血审核记录》：A4 纵向、黑白可辨。

    与 xlsx 那份是同一批袋次、同一份口径，区别在**给谁看**：

    * xlsx 给信息科在电脑上核（可筛选、可跳转、可超链接点回原始记录）；
    * HTML 给医务科打印（装订、圈注、签字），A4 分页、表头重复、黑白可辨。

    附带**漏环统计**（按环节与责任科室）：这一段的数只按科室与环节聚合，
    不出现袋号与患者标识。统计口径只取已闭环链与已超时链，在途未超时的
    挂起链既不计入漏环也不计入分母。
    """
    from .audit.print_report import export_printable_report

    moment = at or datetime.now()
    chains, _rejections, _source = _collect_chains(
        input_path=input_path,
        db_url=db_url,
        include_drill=include_drill,
        at=moment,
    )
    summary = export_printable_report(
        chains,
        out_path,
        now=moment,
        source_label=source_label or (input_path.name if input_path else "受理台"),
        include_drill=include_drill,
    )
    return summary.to_dict()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m blood_audit.cli",
        description="临床用血审核闭环系统 · 运维通道",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    replay_parser = sub.add_parser(
        "replay", help="回放一张床旁投递表，产出判定与袋链"
    )
    replay_parser.add_argument(
        "--input", required=True, help="床旁投递表路径（xlsx / csv）"
    )
    replay_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )

    fieldcheck_parser = sub.add_parser(
        "fieldcheck",
        help="字段级体检：查一张投递表哪一袋、哪一环、哪一栏不对",
    )
    fieldcheck_parser.add_argument(
        "--input", required=True, help="床旁投递表路径（xlsx / csv）"
    )
    fieldcheck_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )

    sub.add_parser(
        "selfcheck",
        help="启动自检：逐项核对凭据位，缺哪几项、该从哪个系统取",
    )

    error_codes_parser = sub.add_parser(
        "error-codes",
        help="全系统错误码总表：码 · 含义 · 处置建议（前端与导出物同源）",
    )
    error_codes_parser.add_argument(
        "--out",
        default="",
        help="同时落一份 CSV（默认不落盘，只打印）",
    )

    summary_parser = sub.add_parser(
        "summary",
        help="运行摘要：受理 / 闭环 / 漏环 / 告警 / 失败 / 耗时（可直接贴群）",
    )
    summary_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认用 BLOOD_AUDIT_DB_URL）",
    )
    summary_parser.add_argument(
        "--batch",
        default="当前累计",
        help="批次名（写进摘要，便于对账时说得清口径）",
    )

    matrix_parser = sub.add_parser(
        "gold-matrix",
        help="判定内核对拍人工标注集：混淆矩阵、漏环召回率与拒判率",
    )
    matrix_parser.add_argument(
        "--gold",
        default="tests/gold/cases.tsv",
        help="人工标注集路径（默认 tests/gold/cases.tsv）",
    )
    matrix_parser.add_argument(
        "--out-dir",
        default="reports",
        help="产物目录（默认 reports）",
    )

    drill_parser = sub.add_parser(
        "drill",
        help="演练模式：注入模拟袋次跑通九环节全链（不碰生产数据）",
    )
    drill_parser.add_argument(
        "--bags", type=int, default=3, help="注入的模拟袋次数（默认 3）"
    )
    drill_parser.add_argument(
        "--seed", type=int, default=20260101, help="确定性种子（默认 20260101）"
    )
    drill_parser.add_argument(
        "--capacity",
        type=int,
        default=200,
        help="常规在途上限，超限先拒收（默认 200）",
    )
    drill_parser.add_argument(
        "--emergency-capacity",
        type=int,
        default=60,
        help="急救在途额度（默认 60）",
    )
    drill_parser.add_argument(
        "--emergency-every",
        type=int,
        default=0,
        help="每隔几条插一条急救用血（0 = 不插）",
    )
    drill_parser.add_argument(
        "--dept", default="普外科", help="模拟袋次的申请科室（默认 普外科）"
    )
    drill_parser.add_argument(
        "--out-dir", default="data/drill", help="演练记录目录（默认 data/drill）"
    )
    drill_parser.add_argument(
        "--db-url",
        default="",
        help="演练记录写进哪个库（默认不写库，只落 out-dir 下的 JSONL）",
    )
    drill_parser.add_argument(
        "--write-to-store",
        action="store_true",
        help="把演练记录写进库（带演练标记；导出与统计默认排除）",
    )

    pull_parser = sub.add_parser(
        "fhir-pull",
        help="从院内 FHIR 服务器拉一轮增量（游标续传，重复的不重拉）",
    )
    pull_parser.add_argument(
        "--resource-type",
        action="append",
        default=None,
        help="只拉这一类资源（可重复；默认六类全拉）",
    )
    pull_parser.add_argument(
        "--replay",
        action="store_true",
        help="不拉新数据，只重放失败清单里的那几条",
    )
    pull_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )
    pull_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认取 BLOOD_AUDIT_DB_URL 或 SQLite 默认库）",
    )

    drift_parser = sub.add_parser(
        "sql-drift",
        help="查只读视图的列结构与列名映射配置对不对得上（缺列/改类型/新增列）",
    )
    drift_parser.add_argument(
        "--dsn",
        default="",
        help="台账库只读连接串（默认取环境变量 BLOOD_DB_DSN）",
    )
    drift_parser.add_argument(
        "--mapping",
        default="",
        help="列名映射配置路径（默认用随包分发的那份）",
    )
    drift_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )

    poll_parser = sub.add_parser(
        "inbox-poll",
        help="扫一遍床旁投递目录：收表、登记批次、归档回执，接进主链",
    )
    poll_parser.add_argument(
        "--inbox",
        default="",
        help="投递目录（默认取 BLOOD_INBOX_DIR 或 data/inbox）",
    )
    poll_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )
    poll_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认取 BLOOD_AUDIT_DB_URL 或 SQLite 默认库）",
    )
    poll_parser.add_argument(
        "--no-advance",
        action="store_true",
        help="只收表登记，不接进主链（排障时用）",
    )

    failure_modes_parser = sub.add_parser(
        "failure-modes",
        help="失败路径清单：各通道出错时对照表查处置动作，并核对清单与错误码表有没有漂移",
    )
    failure_modes_parser.add_argument(
        "--out",
        default="reports/failure-modes.md",
        help="清单报告落盘路径（默认 reports/failure-modes.md）",
    )
    failure_modes_parser.add_argument(
        "--check",
        action="store_true",
        help="只核对清单与错误码表是否对齐，不落盘（漂移时退出码 2）",
    )

    stage_parser = sub.add_parser(
        "stage-config",
        help="查环节配置：当前生效哪一版、院里增了哪些环、减了哪些环",
    )
    stage_parser.add_argument(
        "--config",
        default="",
        help="环节配置路径（默认用随包分发的那份）",
    )
    stage_parser.add_argument(
        "--versions-dir",
        default="",
        help="历史版本归档目录（默认 chain/stages_versions）",
    )
    stage_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )

    duty_parser = sub.add_parser(
        "duty-roster",
        help="查某一时刻谁在当班，并列出跨班交接清单",
    )
    duty_parser.add_argument(
        "--at",
        default="",
        help="查询时刻（YYYY-MM-DD HH:MM，默认当前时间）",
    )
    duty_parser.add_argument(
        "--duty-table", default="", help="值班表路径（默认用随包分发的那份）"
    )
    duty_parser.add_argument("--dept", default="", help="只看某个科室")
    duty_parser.add_argument("--role", default="", help="只看某个责任岗位")
    duty_parser.add_argument(
        "--input",
        default="",
        help="床旁投递表路径：给了就算这张表的跨班交接清单",
    )
    duty_parser.add_argument(
        "--out-dir", default="out", help="产物目录（默认 out）"
    )

    rejections_parser = sub.add_parser(
        "admission-rejections",
        help="查准入拒收台账：那些没进来的申请，各自是因为什么",
    )
    rejections_parser.add_argument(
        "--bag-no",
        default="",
        help="只看某个袋次（默认列全部）",
    )
    rejections_parser.add_argument(
        "--emergency-only",
        action="store_true",
        help="只看急救袋次的拒收",
    )
    rejections_parser.add_argument(
        "--limit",
        type=int,
        default=50,
        help="最多列几条（默认 50）",
    )
    rejections_parser.add_argument(
        "--out",
        default="",
        help="产物路径（默认 out/admission-rejections.json）",
    )

    arbitration_parser = sub.add_parser(
        "arbitration",
        help="查跨段口径的待裁定冲突：血库与床旁两套记录对不上的那几条",
    )
    arbitration_parser.add_argument(
        "--bag-no",
        default="",
        help="只看某个袋次（默认列全部在途）",
    )
    adjudication_parser = sub.add_parser(
        "adjudicate",
        help="人工裁定一条跨段口径冲突：选一侧、写裁定人与理由，回写链上",
    )
    adjudication_parser.add_argument("--bag-no", required=True, help="袋号")
    adjudication_parser.add_argument(
        "--field",
        required=True,
        help="要裁定的字段（如 procedure_started_at）",
    )
    adjudication_parser.add_argument(
        "--side",
        required=True,
        choices=["blood_bank", "bedside"],
        help="裁定取哪一侧：blood_bank（血库）/ bedside（床旁）",
    )
    adjudication_parser.add_argument("--by", required=True, help="裁定人工号")
    adjudication_parser.add_argument("--dept", default="", help="裁定人科室")
    adjudication_parser.add_argument(
        "--reason",
        required=True,
        help="裁定理由（必填，事后复核靠它）",
    )

    export_parser = sub.add_parser(
        "export",
        help="导出《临床用血审核记录》xlsx：主表每袋一行 + 环节明细每袋九行",
    )
    export_parser.add_argument(
        "--input",
        default="",
        help="床旁投递表路径（xlsx / csv）；留空则从受理台落库里导",
    )
    export_parser.add_argument(
        "--out",
        default="out/临床用血审核记录.xlsx",
        help="导出文件路径（默认 out/临床用血审核记录.xlsx）",
    )
    export_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认用 BLOOD_AUDIT_DB_URL）",
    )
    export_parser.add_argument(
        "--include-drill",
        action="store_true",
        help="把演练袋次一并导出（默认排除：演练不是真实用血单）",
    )
    export_parser.add_argument(
        "--source-label",
        default="",
        help="来源标注（底稿上写给人看的来源名）",
    )
    export_parser.add_argument(
        "--fhir-base-url",
        default="",
        help="FHIR 服务地址；明细表的来源坐标点进去会跳到对应资源",
    )

    print_parser = sub.add_parser(
        "export-print",
        help="导出可打印 HTML 版《临床用血审核记录》：A4 纵向 + 漏环统计",
    )
    print_parser.add_argument(
        "--input",
        default="",
        help="床旁投递表路径（xlsx / csv）；留空则从受理台落库里导",
    )
    print_parser.add_argument(
        "--out",
        default="out/临床用血审核记录.html",
        help="导出文件路径（默认 out/临床用血审核记录.html）",
    )
    print_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认用 BLOOD_AUDIT_DB_URL）",
    )
    print_parser.add_argument(
        "--include-drill",
        action="store_true",
        help="把演练袋次一并导出（默认排除：演练不是真实用血单）",
    )
    print_parser.add_argument(
        "--source-label",
        default="",
        help="来源标注（底稿上写给人看的来源名）",
    )

    reconcile_parser = sub.add_parser(
        "reconcile",
        help="回写一致性对账：比对链状态与 EMR 侧记录，列出对不上的那几条",
    )
    reconcile_parser.add_argument(
        "--bag-no",
        default="",
        help="只对某个袋号（默认对全部在范围里的袋次）",
    )
    reconcile_parser.add_argument(
        "--reports-dir",
        default="reports",
        help="对账清单落盘目录（默认 reports）",
    )
    reconcile_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认用 BLOOD_AUDIT_DB_URL）",
    )
    reconcile_parser.add_argument(
        "--emr-base-url",
        default="",
        help="EMR 写回地址（默认用环境变量 EMR_BASE_URL）",
    )
    reconcile_parser.add_argument(
        "--emr-token",
        default="",
        help="EMR 写回令牌（默认用环境变量 EMR_API_TOKEN）",
    )

    replay_parser = sub.add_parser(
        "writeback-replay",
        help="人工重放一笔写回：重新排队并当场重发同一份报文（幂等键照旧）",
    )
    replay_parser.add_argument(
        "--bag-no",
        required=True,
        help="要重放的袋号",
    )
    replay_parser.add_argument(
        "--writeback-type",
        default="",
        help="写回类型（输后管理 / 不良反应）；留空则取该袋待办里的那一笔",
    )
    replay_parser.add_argument(
        "--by",
        required=True,
        help="处理人工号（留痕用，事后查得到是谁按的）",
    )
    replay_parser.add_argument(
        "--reason",
        required=True,
        help="重放理由（必填，事后复核靠它）",
    )
    replay_parser.add_argument(
        "--requeue-only",
        action="store_true",
        help="只重新排队，等常驻巡检按退避节奏重发（不立刻发请求）",
    )
    replay_parser.add_argument(
        "--db-url",
        default="",
        help="受理台落库连接串（默认用 BLOOD_AUDIT_DB_URL）",
    )
    replay_parser.add_argument(
        "--emr-base-url",
        default="",
        help="EMR 写回地址（默认用环境变量 EMR_BASE_URL）",
    )
    replay_parser.add_argument(
        "--emr-token",
        default="",
        help="EMR 写回令牌（默认用环境变量 EMR_API_TOKEN）",
    )
    return parser


def reconcile(
    *,
    bag_no: str = "",
    reports_dir: Path = Path("reports"),
    db_url: str = "",
    emr_base_url: str = "",
    emr_token: str = "",
    at: datetime | None = None,
) -> dict[str, Any]:
    """回写一致性对账：比对链状态与 EMR 侧记录，产出不一致清单。

    **只读**：不改链状态、不触发写回。清单逐条给处置建议（重放写回 /
    人工核对 / 标记为不可回写），处置由人决定。

    产物落 ``reports/reconcile-<日期>.csv``（袋号 / 差异类型 / 建议动作）。
    """
    from .outbound import Deliverer, HttpOutboundTransport
    from .stream.store import StreamStore
    from .writeback.emr import EmrWritebackClient
    from .writeback.reconcile import Reconciler, write_reconcile_csv

    settings = load_settings()
    store = StreamStore(db_url or settings.audit_db_url)
    client = EmrWritebackClient(
        Deliverer(HttpOutboundTransport()),
        emr_base_url or settings.get("EMR_BASE_URL"),
        emr_token or settings.get("EMR_API_TOKEN"),
    )
    moment = at or datetime.now()
    report = Reconciler(store, client).run(bag_no=bag_no, at=moment)
    date_text = moment.strftime("%Y-%m-%d")
    report_path = write_reconcile_csv(
        report, reports_dir / f"reconcile-{date_text}.csv"
    )
    return {
        "at": moment.isoformat(sep=" "),
        "checked_bags": report.checked_bags,
        "checked_records": report.checked_records,
        "channel_ok": report.channel_ok,
        "channel_code": report.channel_code,
        "channel_reason": report.channel_reason,
        "channel_disposition": report.channel_disposition,
        "counts": report.counts(),
        "diffs": [diff.to_dict() for diff in report.diffs],
        "report_path": str(report_path),
    }


def replay_writeback(
    *,
    bag_no: str,
    writeback_type: str = "",
    by: str = "",
    reason: str = "",
    requeue_only: bool = False,
    db_url: str = "",
    emr_base_url: str = "",
    emr_token: str = "",
    at: datetime | None = None,
) -> dict[str, Any]:
    """人工重放一笔写回：重新排队，并（默认）当场重发同一份报文。

    自动退避用尽后欠账转人工处理队列；从日对账清单看到「链已闭环但 EMR 无
    记录」时给的建议也是「重放写回」——这两件事都需要一个**能按下去的按钮**。
    本命令就是那个按钮：幂等键照旧，对端据此判重，**不会长出第二份记录**。

    **不改链状态**：链要不要进「已闭环」由主链的推进路径决定，这里只把写回
    这件事做掉。
    """
    from .chain import ChainMachine, load_stage_config
    from .outbound import Deliverer, HttpOutboundTransport
    from .routing import Dispatcher, default_registry, load_route_table
    from .stream.store import StreamStore
    from .wiring import ChainWiring
    from .writeback.queue import PendingWritebackQueue, RetryPolicy

    settings = load_settings()
    store = StreamStore(db_url or settings.audit_db_url)
    registry = default_registry()
    wiring = ChainWiring(
        machine=ChainMachine(load_stage_config()),
        dispatcher=Dispatcher(registry, load_route_table()),
        registry=registry,
        deliverer=Deliverer(HttpOutboundTransport()),
        store=store,
        emr_base_url=emr_base_url or settings.get("EMR_BASE_URL"),
        emr_token=emr_token or settings.get("EMR_API_TOKEN"),
        pending_queue=PendingWritebackQueue(
            policy=RetryPolicy(
                base_seconds=settings.writeback_retry_base_seconds,
                cap_seconds=settings.writeback_retry_cap_seconds,
                max_retries=settings.writeback_max_retries,
                jitter_ratio=settings.writeback_retry_jitter_ratio,
            ),
            store=store,
        ),
    )
    return wiring.replay_writeback_now(
        bag_no,
        writeback_type,
        subject=by,
        reason=reason,
        at=at,
        requeue_only=requeue_only,
    )


def admission_rejections(
    *,
    bag_no: str = "",
    emergency_only: bool = False,
    limit: int = 50,
) -> dict[str, Any]:
    """列出**准入拒收台账**：那些没进来的申请，各自是因为什么。

    从落库的台账里读——**受理台没起也能查**（事后解释「这条为什么没进来」
    往往是在下班之后）。
    """
    from .stream.store import StreamStore

    settings = load_settings()
    store = StreamStore(settings.audit_db_url)
    rows = store.list_admission_rejections(
        limit=max(1, int(limit)),
        emergency_only=bool(emergency_only),
        bag_no=bag_no.strip(),
    )
    return {
        "rejections": rows,
        "count": len(rows),
        "policy_version": settings.admission_policy_version,
        "capacity": settings.admission_capacity,
        "emergency_capacity": settings.emergency_capacity,
    }


def arbitration(*, bag_no: str = "") -> dict[str, Any]:
    """列出**待裁定**的跨段口径冲突（血库与床旁两套记录对不上的那几条）。

    从落库的链状态里读——**受理台没起也能查**（排障时往往是夜里）。
    """
    from .stream.store import StreamStore

    settings = load_settings()
    store = StreamStore(settings.audit_db_url)
    pending: list[dict[str, Any]] = []
    for snapshot in store.load_chains(include_terminal=True):
        if bag_no and snapshot.bag_no != bag_no:
            continue
        state = snapshot.arbitration
        if not state.get("pending"):
            continue
        for item in state.get("items") or []:
            pending.append(
                {
                    "bag_no": snapshot.bag_no,
                    "stage": item.get("stage", ""),
                    "field_name": item.get("field_name", ""),
                    "label": item.get("label", ""),
                    "reason": item.get("reason", ""),
                    "request_id": item.get("request_id", ""),
                    "responsible_dept": item.get("responsible_dept", ""),
                    "responsible_staff": item.get("responsible_staff", ""),
                    "created_at": item.get("created_at", ""),
                    "blood_bank": dict(item.get("blood_bank") or {}),
                    "bedside": dict(item.get("bedside") or {}),
                }
            )
    return {"pending": pending, "count": len(pending)}


def adjudicate(
    bag_no: str,
    field_name: str,
    *,
    chosen_side: str,
    adjudicator: str,
    adjudicator_dept: str = "",
    reason: str = "",
) -> dict[str, Any]:
    """人工裁定一条跨段口径冲突：选一侧，写裁定人与理由，回写链上。

    受理台没起时也能裁定——裁定结果**落进链上**（值写回 + 事件链留痕），
    受理台起来后读到的是已经裁定过的链。
    """
    from .audit.chain_store import AuditChainStore, records_from_events
    from .chain.adjudication import (
        SIDE_BEDSIDE,
        SIDE_BLOOD_BANK,
        AdjudicationError,
        apply_choice,
        collect_cross_records,
        decided_fields,
        record_decision,
    )
    from .stream.store import StreamStore
    from .wiring import rebuild_chain

    if chosen_side not in (SIDE_BLOOD_BANK, SIDE_BEDSIDE):
        raise AdjudicationError(
            f"裁定只能选血库侧或床旁侧，收到的来源侧是 {chosen_side!r}",
            code="E_ARBITRATION_SIDE_INVALID",
            field_path="chosen_side",
            value=chosen_side,
        )
    if not reason.strip():
        raise AdjudicationError(
            "裁定必须写明理由：只有结论没有理由的裁定，事后没法复核",
            code="E_ARBITRATION_NO_REQUEST",
            field_path="reason",
            value=reason,
        )

    settings = load_settings()
    store = StreamStore(settings.audit_db_url)
    audit = AuditChainStore(engine=store.engine)
    snapshot = store.get_chain(bag_no)
    if snapshot is None:
        raise AdjudicationError(
            f"找不到袋次 {bag_no}",
            code="E_ARBITRATION_CHAIN_MISSING",
            field_path="bag_no",
            value=bag_no,
        )
    chain = rebuild_chain(snapshot)

    decided = decided_fields(chain)
    if field_name in decided:
        raise AdjudicationError(
            f"这条跨段冲突已经裁定过了（裁定人 {decided[field_name].get('adjudicator', '')}）",
            code="E_ARBITRATION_ALREADY_RESOLVED",
            field_path="field_name",
            value=field_name,
        )

    record = None
    for item in collect_cross_records(chain):
        if item.field_path == field_name and item.side == chosen_side:
            record = item
            break
    if record is None:
        raise AdjudicationError(
            f"袋次 {bag_no} 上没有 {field_name} 的{chosen_side}侧记录，无法裁定",
            code="E_ARBITRATION_NO_REQUEST",
            field_path="field_name",
            value=field_name,
        )

    apply_choice(chain, field_name, value=record.value, at=record.at)
    now = datetime.now()
    record_decision(
        chain,
        field_name,
        chosen_side=chosen_side,
        adjudicator=adjudicator,
        adjudicator_dept=adjudicator_dept,
        reason=reason,
        at=now,
    )
    event = arbitration_resolved_event(
        bag_no,
        at=now,
        request_id=f"{bag_no}:arbitration:{field_name}",
        stage=chain.stage,
        field_name=field_name,
        label=field_name,
        chosen_side=chosen_side,
        chosen_value=record.value,
        adjudicator=adjudicator,
        adjudicator_dept=adjudicator_dept,
        reason=reason,
    )
    _append_chain_event(
        chain,
        "arbitration.resolved",
        at=now,
        subject=adjudicator,
        field_path=field_name,
        detail={
            "field_name": field_name,
            "chosen_side": chosen_side,
            "chosen_value": record.value.isoformat(sep=" ")
            if isinstance(record.value, datetime)
            else record.value,
            "adjudicator": adjudicator,
            "adjudicator_dept": adjudicator_dept,
            "reason": reason,
            "source_anchor": record.source_anchor,
        },
    )
    state = dict(chain.fields.get("arbitration") or {})
    items = [
        item
        for item in (state.get("items") or [])
        if item.get("field_name") != field_name
    ]
    if items:
        state["items"] = items
        state["count"] = len(items)
        chain.fields["arbitration"] = state
    else:
        chain.fields.pop("arbitration", None)

    with store.session() as session, session.begin():
        store.apply_chain(chain, [event], at=now, session=session)
        audit.apply_transition(
            chain,
            records_from_events([event]),
            at=now,
            session=session,
        )

    return {
        "bag_no": bag_no,
        "field_name": field_name,
        "chosen_side": chosen_side,
        "chosen_side_label": "血库" if chosen_side == SIDE_BLOOD_BANK else "床旁",
        "chosen_value": record.value.isoformat(sep=" ")
        if isinstance(record.value, datetime)
        else record.value,
        "adjudicator": adjudicator,
        "adjudicator_dept": adjudicator_dept,
        "at": now.isoformat(sep=" "),
        "reason": reason,
    }


def _print_run_summary(
    *,
    batch: str,
    accepted: int,
    closed: int = 0,
    missed: int = 0,
    alerts: int = 0,
    failed: int = 0,
    elapsed_seconds: float = 0.0,
    notes: tuple[str, ...] = (),
) -> None:
    """批处理结束：打印一份运行摘要（**能直接贴进工作群**）。

    口径与常驻受理台启动时打印的那段、巡检一轮打印的那段**完全一致**——
    六个数同一套定义，贴到群里别人才不用问「这个数是哪来的」。
    """
    from .run_summary import RunSummary

    summary = RunSummary(
        accepted=accepted,
        closed=closed,
        missed=missed,
        alerts=alerts,
        failed=failed,
        elapsed_seconds=elapsed_seconds,
        batch=batch,
        notes=notes,
    )
    print()
    print(summary.to_text())


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "selfcheck":
        report = self_check(load_settings())
        print(check_report_text(report))
        return 0 if report.ok else 2

    if args.command == "error-codes":
        from .audit.error_registry import (
            central_error_table,
            duplicate_codes,
            render_error_table_markdown,
            write_error_table_csv,
        )

        rows = central_error_table()
        print(render_error_table_markdown())
        print(f"共 {len(rows)} 个错误码。")
        duplicates = duplicate_codes()
        if duplicates:
            print(f"注意：{len(duplicates)} 个码在多张表里重复登记：{'、'.join(duplicates)}")
        if args.out:
            path = write_error_table_csv(args.out)
            print(f"错误码总表已落盘：{path}")
        return 0

    if args.command == "summary":
        from .run_summary import collect_summary
        from .stream.store import StreamStore

        settings = load_settings()
        db_url = args.db_url or settings.audit_db_url
        try:
            store = StreamStore(db_url)
            summary = collect_summary(store, batch=args.batch)
        except Exception as exc:
            print(f"读台账失败：{exc}", file=sys.stderr)
            return 2
        print(summary.to_text())
        return 0

    if args.command == "replay":
        started = time.perf_counter()
        try:
            summary = replay(Path(args.input), Path(args.out_dir))
        except IngestError as exc:
            print(f"受理失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"受理完成：袋次 {summary['bags']} 条 · 判定 {summary['verdicts']} 条 · "
            f"问题 {summary['issues']} 条"
        )
        print(f"编码：{summary['encoding']}｜表头：{summary['header_lines']} 行")
        print(f"判定明细：{summary['verdicts_path']}")
        print(f"袋链明细：{summary['chain_path']}")
        _print_run_summary(
            batch="床旁投递表回放（replay）",
            accepted=int(summary["bags"]),
            missed=int(summary["verdicts"]),
            failed=int(summary["refusals"]),
            elapsed_seconds=time.perf_counter() - started,
            notes=(f"受理期问题 {summary['issues']} 处（不阻断受理，逐条见产物明细）",),
        )
        return 0

    if args.command == "fieldcheck":
        started = time.perf_counter()
        try:
            summary = fieldcheck(Path(args.input), Path(args.out_dir))
        except IngestError as exc:
            print(f"受理失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"字段体检：袋次 {summary['bags']} 条 · 环节缺口 {summary['stage_gaps']} 处 "
            f"· 字段问题 {summary['field_gaps']} 处"
        )
        if summary["absent_columns"]:
            print(
                "这张表没有这几栏（该来源不作证，不据此下「缺项」结论）："
                + "、".join(summary["absent_columns"])
            )
        print(f"其中 {summary['blocking_bags']} 条链有「这一格坏了」的问题：")
        for line in summary["lines"]:
            print(line)
        print(f"字段级明细：{summary['report_path']}")
        _print_run_summary(
            batch="字段级体检（fieldcheck）",
            accepted=int(summary["bags"]),
            missed=int(summary["stage_gaps"]),
            failed=int(summary["blocking_bags"]),
            elapsed_seconds=time.perf_counter() - started,
            notes=("「这一格坏了」的袋数计入失败数：这些格子不补，链走不下去",),
        )
        return 0

    if args.command == "gold-matrix":
        from .audit.gold_matrix import (
            file_sha256,
            load_gold_records,
            render_markdown,
            run_matrix,
            write_misjudged_csv,
        )

        gold_path = Path(args.gold)
        out_dir = Path(args.out_dir)
        try:
            records = load_gold_records(gold_path)
        except (FileNotFoundError, ValueError) as exc:
            print(f"读标注集失败：{exc}", file=sys.stderr)
            return 2
        matrix = run_matrix(
            records,
            source_path=str(gold_path),
            source_sha256=file_sha256(gold_path),
        )
        out_dir.mkdir(parents=True, exist_ok=True)
        report_path = out_dir / "gold-matrix.md"
        report_path.write_text(render_markdown(matrix), encoding="utf-8")
        misjudged_path = write_misjudged_csv(matrix, out_dir / "misjudged.csv")
        print(
            f"对拍完成：{matrix.total} 例 · "
            f"precision {matrix.precision:.3f} / recall {matrix.recall:.3f} / "
            f"漏环召回 {matrix.missing_ring_recall:.3f} / "
            f"拒判率 {matrix.refusal_rate:.3f}"
        )
        print(f"误报 {matrix.false_positive} 条 · 漏判 {matrix.false_negative} 条")
        print(f"矩阵报告：{report_path}")
        print(f"误判明细：{misjudged_path}")
        return 0

    if args.command == "drill":
        from .drill import DrillOptions, DrillRunner

        started = time.perf_counter()
        options = DrillOptions(
            bags=max(0, int(args.bags)),
            seed=int(args.seed),
            capacity=max(1, int(args.capacity)),
            emergency_capacity=max(1, int(args.emergency_capacity)),
            emergency_every=max(0, int(args.emergency_every)),
            dept=str(args.dept),
            out_dir=Path(args.out_dir),
            store_url=str(args.db_url),
            write_to_store=bool(args.write_to_store),
        )
        report = DrillRunner(options).run()
        print(report.summary_text())
        for decision in report.decisions:
            if decision.admitted:
                continue
            print(f"拒收：{decision.bag_no} · {decision.code} · {decision.reason}")
        failed_handshake = [h for h in report.handshakes if not h.ok]
        if failed_handshake:
            print(
                f"替身通道握手失败 {len(failed_handshake)} 条："
                + "；".join(f"{h.node_id} {h.reason}" for h in failed_handshake)
            )
        print(f"演练记录：{report.records_path}")
        print(f"演练摘要：{report.summary_path}")
        rejected = sum(1 for decision in report.decisions if not decision.admitted)
        _print_run_summary(
            batch="演练模式全链跑通（drill）",
            accepted=int(report.admitted),
            closed=int(report.closed),
            failed=rejected + len(failed_handshake),
            elapsed_seconds=time.perf_counter() - started,
            notes=("演练袋次带 DRILL- 前缀单独存放，不混入真实审核记录",),
        )
        return 0 if report.closed == report.admitted else 1

    if args.command == "sql-drift":
        dsn = str(args.dsn or "") or load_settings().get("BLOOD_DB_DSN")
        if not dsn:
            print(
                "没找到只读视图连接串：请设置环境变量 BLOOD_DB_DSN"
                "（输血科台账库的只读账号），或用 --dsn 指定",
                file=sys.stderr,
            )
            return 2
        try:
            payload = sql_drift(
                dsn,
                Path(args.out_dir),
                Path(args.mapping) if args.mapping else None,
            )
        except IngestError as exc:
            print(f"探列失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"列名映射配置版本 {payload['mapping_version']} · "
            f"共 {payload['items']} 条结构差异 · 阻断 {payload['blocking']} 条"
        )
        for view in payload["views"]:
            added = len(view["items"])
            print(
                f"  视图 {view['view']}：探到 {len(view['probed_columns'])} 列 · "
                f"差异 {added} 条"
                + (f" · 阻断 {view['blocking_count']} 条" if view["blocking_count"] else "")
            )
            for item in view["items"]:
                print(f"    · {item['kind']}｜{item['suggestion']}")
        print(f"结构诊断：{payload['report_path']}")
        return 2 if payload["blocking"] else 0

    if args.command == "fhir-pull":
        try:
            summary = fhir_pull(
                args.resource_type,
                Path(args.out_dir),
                replay=bool(args.replay),
                db_url=str(args.db_url),
            )
        except IngestError as exc:
            print(f"增量拉取失败：{exc}", file=sys.stderr)
            return 2
        action = "重放" if args.replay else "拉取"
        print(
            f"{action}完成：翻页 {summary['pages']} · 取回 {summary['fetched']} 条 · "
            f"入库 {summary['ingested']} 条 · 重复 {summary['duplicates']} 条 · "
            f"重复发血 {summary['duplicate_dispenses']} 条 · "
            f"资源缺失 {summary['missing']} 条 · 待重放 {summary['failed_count']} 条"
        )
        for resource_type, cursor in summary["cursors_after"].items():
            print(f"  游标 {resource_type}：{cursor or '（空）'}")
        for item in summary["failed"]:
            print(f"  待重放：{item['resource_key']} · {item['code']} · {item['message']}")
        print(f"运行摘要：{summary['report_path']}")
        return 0 if summary["failed_count"] == 0 else 1

    if args.command == "inbox-poll":
        settings = load_settings()
        started = time.perf_counter()
        inbox = Path(args.inbox) if args.inbox else settings.inbox_dir
        try:
            payload = inbox_poll(
                inbox,
                Path(args.out_dir),
                db_url=str(args.db_url),
                advance=not bool(args.no_advance),
            )
        except IngestError as exc:
            print(f"投递目录扫描失败：{exc}", file=sys.stderr)
            return 2
        counts = payload["counts"]
        print(
            f"投递目录扫描：受理 {counts['accepted']} 张 · "
            f"已接收过 {counts['duplicate']} 张 · "
            f"未写完 {counts['deferred']} 张 · "
            f"挂起 {counts['held']} 张 · "
            f"拒收 {counts['rejected']} 张"
        )
        for outcome in payload["outcomes"]:
            if outcome["status"] in {"held", "rejected"}:
                print(f"  {outcome['file_name']}：{outcome['status']} · {outcome['code']} · {outcome['message']}")
        if payload["advanced"]:
            print(f"接进主链 {len(payload['advanced'])} 袋 · 判定 {payload['verdicts']} 条")
            for item in payload["advanced"]:
                if item["stopped_reason"]:
                    print(
                        f"  {item['bag_no']}：推进到第 {item['reached_seq']} 环"
                        f"（{item['reached_stage']}）· {item['stopped_reason']}"
                    )
        print(f"运行摘要：{payload['report_path']}")
        print(f"判定明细：{payload['verdicts_path']}")
        _print_run_summary(
            batch="床旁投递目录扫描（inbox-poll）",
            accepted=int(counts["accepted"]),
            missed=int(payload.get("verdicts", 0) or 0),
            failed=int(counts["rejected"]),
            elapsed_seconds=time.perf_counter() - started,
            notes=(
                f"已接收过 {counts['duplicate']} 张（重复投递不重复登记）· "
                f"未写完 {counts['deferred']} 张 · 挂起 {counts['held']} 张",
            ),
        )
        return 0

    if args.command == "failure-modes":
        from .audit.failure_manifest import (
            check_manifest_alignment,
            failure_manifest_rows,
            render_manifest_markdown,
        )

        rows = failure_manifest_rows()
        drift = check_manifest_alignment()
        if drift:
            print(
                f"失败路径清单与错误码注册表**不一致**（{len(drift)} 处漂移）：",
                file=sys.stderr,
            )
            for item in drift:
                print(f"  · {item}", file=sys.stderr)
            return 2
        print(f"失败路径清单：{len(rows)} 条，与错误码注册表逐条对齐")
        surfaces = sorted({row["surface_label"] for row in rows})
        print(f"覆盖通道：{'、'.join(surfaces)}")
        if args.check:
            print("（--check：只核对，未落盘）")
            return 0
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(render_manifest_markdown(), encoding="utf-8")
        print(f"清单报告：{out_path}")
        return 0

    if args.command == "stage-config":
        try:
            payload = stage_config(
                config_path=Path(args.config) if args.config else None,
                versions_dir=Path(args.versions_dir) if args.versions_dir else None,
                out_dir=Path(args.out_dir),
            )
        except ChainTransitionError as exc:
            print(f"环节配置装载失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"当前生效 {payload['version']}（{payload['effective_from']} 起）"
            f"｜制度基线 {payload['baseline_version']}"
            f"｜共 {payload['stage_count']} 环"
        )
        if payload["added"]:
            print("本院增的环（依据待补）：")
            for row in payload["added"]:
                print(
                    f"  · 第 {row['seq']} 环 {row['stage']}"
                    f"（时限 {row['deadline_minutes']} 分钟 · {row['basis_status']}）"
                )
        if payload["removed"]:
            print("本院减的环（留痕）：")
            for row in payload["removed"]:
                print(
                    f"  · {row['stage']}：{row['reason']}（审批人 {row['approved_by']}）"
                )
        if payload["changed"]:
            print("口径变化：")
            for row in payload["changed"]:
                print(f"  · {row['stage']}：{row['change']}")
        if not (payload["added"] or payload["removed"] or payload["changed"]):
            print("与制度基线一致：本院未增减环节。")
        print(f"明细：{payload['path']}")
        return 0

    if args.command == "duty-roster":
        at = datetime.now()
        if args.at:
            try:
                at = datetime.strptime(args.at, "%Y-%m-%d %H:%M")
            except ValueError:
                print(
                    f"时刻写法非法：{args.at!r}（应为 YYYY-MM-DD HH:MM）",
                    file=sys.stderr,
                )
                return 2
        try:
            payload = duty_roster(
                at,
                duty_path=Path(args.duty_table) if args.duty_table else None,
                dept=str(args.dept),
                role=str(args.role),
                input_path=Path(args.input) if args.input else None,
                out_dir=Path(args.out_dir),
            )
        except IngestError as exc:
            print(f"值班表读取失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"值班表 {payload['duty_version']}（交接窗 {payload['handover_window_minutes']} 分钟）"
            f"｜查询时刻 {payload['at']}"
        )
        for row in payload["roster"]:
            if row["staff_id"]:
                who = f"{row['staff_id']}（{row['shift']}）"
                extra = ""
            else:
                who = "—"
                if row["incoming_staff_id"]:
                    extra = (
                        f"，下一班 {row['incoming_shift']} {row['incoming_staff_id']}"
                        f" {row['boundary_at'] or ''}".rstrip()
                    )
                else:
                    extra = "，该岗位没排班"
            handover = (
                f"{row['outgoing_staff_id'] or '—'} → {row['incoming_staff_id'] or '—'}"
                if row["outgoing_staff_id"] or row["incoming_staff_id"]
                else "—"
            )
            print(
                f"  {row['dept']}｜{row['role']}｜{row['phase_label']}｜当班 {who}{extra}"
                f"｜交接 {handover}"
            )
        if payload["handover_items"]:
            print(f"跨班交接清单 {len(payload['handover_items'])} 条：")
            for item in payload["handover_items"]:
                print(
                    f"  {item['bag_no']}｜{item['stage']}｜{item['todo']}｜"
                    f"{item['from_staff_id']} → {item['to_staff_id']}"
                )
        elif args.input:
            print("跨班交接清单：此刻不在交接窗内，没有要交的班")
        if payload["no_roster_bags"]:
            print(
                f"另有 {len(payload['no_roster_bags'])} 条链的科室没有排班记录"
                "（停在原地标红，等兜底路由接手）："
            )
            for item in payload["no_roster_bags"]:
                print(
                    f"  {item['bag_no']}｜{item['dept']}·{item['role']}｜{item['stage']}"
                    f"｜{item['code']}"
                )
        print(f"运行摘要：{payload['report_path']}")
        return 0

    if args.command == "admission-rejections":
        payload = admission_rejections(
            bag_no=str(args.bag_no),
            emergency_only=bool(args.emergency_only),
            limit=int(args.limit),
        )
        items = payload["rejections"]
        out_path = Path(str(args.out) or "out/admission-rejections.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        print(
            f"准入拒收台账：{len(items)} 条"
            f"（口径版本 {payload['policy_version']}｜当前配置：常规上限 "
            f"{payload['capacity']} 条·急救额度 {payload['emergency_capacity']} 条；"
            "各条**当时**的在途数与上限见下）"
        )
        for item in items:
            print(
                f"  {item['at']}｜{item['bag_no']}｜{item['requesting_dept'] or '—'}｜"
                f"{item['code']}"
            )
            print(f"    原因：{item['reason']}")
            print(
                f"    依据：{item['basis']}｜当时在途 {item['in_flight']} 条"
                f"（上限 {item['limit']} 条）"
            )
        print(f"台账明细：{out_path}")
        return 0

    if args.command == "arbitration":
        payload = arbitration(bag_no=str(args.bag_no))
        items = payload["pending"]
        if not items:
            print("当前没有待裁定的跨段口径冲突")
            return 0
        print(f"待裁定的跨段口径冲突 {len(items)} 条：")
        for item in items:
            print(
                f"  {item['bag_no']}｜{item['stage']}｜{item['label']}｜"
                f"等 {item['responsible_dept'] or '—'} 裁定"
            )
            print(f"    血库侧：{item['blood_bank'].get('value') or '—'}"
                  f"（{item['blood_bank'].get('source_anchor') or '—'}）")
            print(f"    床旁侧：{item['bedside'].get('value') or '—'}"
                  f"（{item['bedside'].get('source_anchor') or '—'}）")
            print(f"    理由：{item['reason']}")
            print(f"    裁定：python -m blood_audit.cli adjudicate --bag-no "
                  f"{item['bag_no']} --field {item['field_name']} --side "
                  f"blood_bank|bedside --by <工号> --reason \"<理由>\"")
        return 0

    if args.command == "adjudicate":
        try:
            outcome = adjudicate(
                str(args.bag_no),
                str(args.field),
                chosen_side=str(args.side),
                adjudicator=str(args.by),
                adjudicator_dept=str(args.dept),
                reason=str(args.reason),
            )
        except AdjudicationError as exc:
            print(f"裁定未生效：{exc}", file=sys.stderr)
            print(f"处置：{exc.to_dict()['action']}", file=sys.stderr)
            return 2
        print(
            f"裁定已回写：{outcome['bag_no']}｜{outcome['field_name']}｜"
            f"取{outcome['chosen_side_label']}侧｜裁定人 "
            f"{outcome['adjudicator']}·{outcome['adjudicator_dept'] or '—'}"
        )
        print(f"裁定时间 {outcome['at']}｜理由：{outcome['reason']}")
        return 0

    if args.command == "export":
        try:
            payload = export_records(
                input_path=Path(args.input) if args.input else None,
                out_path=Path(args.out),
                db_url=str(args.db_url),
                include_drill=bool(args.include_drill),
                source_label=str(args.source_label),
                fhir_base_url=str(args.fhir_base_url),
            )
        except IngestError as exc:
            print(f"导出失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"审核记录导出完成：袋次 {payload['bags']} 条 · "
            f"主表 {payload['main_rows']} 行 · 环节明细 {payload['detail_rows']} 行 · "
            f"判定与依据 {payload['verdict_rows']} 行 · "
            f"准入拒收 {payload['rejection_rows']} 行"
        )
        print(f"环节配置版本：{payload['config_version']}")
        print(f"审核底稿：{payload['out_path']}")
        return 0

    if args.command == "export-print":
        try:
            payload = export_print(
                input_path=Path(args.input) if args.input else None,
                out_path=Path(args.out),
                db_url=str(args.db_url),
                include_drill=bool(args.include_drill),
                source_label=str(args.source_label),
            )
        except IngestError as exc:
            print(f"导出失败：{exc}", file=sys.stderr)
            return 2
        print(
            f"可打印底稿导出完成：袋次 {payload['bags']} 条 · "
            f"参与统计 {payload['scoped_chains']} 条 · "
            f"在途挂起（不计）{payload['pending_chains']} 条 · "
            f"不参与统计 {payload['excluded_chains']} 条"
        )
        print(
            f"漏环 {payload['missed_total']} 次（其中急救 {payload['emergency']} 次）· "
            f"留痕 {payload['audited_events']} 条 · "
            f"环节配置版本 {payload['config_version']}"
        )
        print(f"可打印底稿：{payload['out_path']}")
        return 0

    if args.command == "reconcile":
        payload = reconcile(
            bag_no=str(args.bag_no),
            reports_dir=Path(args.reports_dir),
            db_url=str(args.db_url),
            emr_base_url=str(args.emr_base_url),
            emr_token=str(args.emr_token),
        )
        if not payload["channel_ok"]:
            print(
                f"对账没跑通：{payload['channel_code']} · {payload['channel_reason']}",
                file=sys.stderr,
            )
            print(f"处置：{payload['channel_disposition']}", file=sys.stderr)
            print(
                "回读失败不等于对端没有记录——本轮不出差异清单，"
                "排除通道故障后重跑。",
                file=sys.stderr,
            )
            return 2
        counts = payload["counts"]
        print(
            f"对账完成：查了 {payload['checked_bags']} 袋 · "
            f"读到对端记录 {payload['checked_records']} 条"
        )
        if not payload["diffs"]:
            print("两边一致，无差异")
        else:
            print(f"不一致 {len(payload['diffs'])} 条：")
            for diff in payload["diffs"]:
                print(
                    f"  {diff['bag_no']}｜{diff['diff_label']}｜"
                    f"{diff['detail']}"
                )
                print(f"    建议动作：{diff['action_label']} · {diff['action_note']}")
        print(f"对账清单：{payload['report_path']}")
        return 0 if not payload["diffs"] else 1

    if args.command == "writeback-replay":
        payload = replay_writeback(
            bag_no=str(args.bag_no),
            writeback_type=str(args.writeback_type),
            by=str(args.by),
            reason=str(args.reason),
            requeue_only=bool(args.requeue_only),
            db_url=str(args.db_url),
            emr_base_url=str(args.emr_base_url),
            emr_token=str(args.emr_token),
        )
        if not payload["ok"]:
            print(
                f"重放未成功：{payload['code']} · {payload['message']}",
                file=sys.stderr,
            )
            if payload.get("disposition"):
                print(f"处置：{payload['disposition']}", file=sys.stderr)
            return 2
        print(payload["message"])
        print(
            f"袋 {payload['bag_no']}｜写回类型 {payload['writeback_type']}｜"
            f"幂等键 {payload['idempotency_key']}｜状态 {payload['status']}｜"
            f"重试次数 {payload['retry_count']}"
        )
        if payload.get("target_resource_id"):
            print(f"目标资源 id：{payload['target_resource_id']}")
        if payload.get("next_retry_at"):
            print(f"下次重试时间：{payload['next_retry_at']}")
        print(f"处理人 {payload.get('subject') or '—'}｜理由：{payload.get('reason') or '—'}")
        print("链状态未改：闭环由主链推进路径决定，重放只把写回这件事做掉。")
        return 0

    parser.error(f"未知子命令：{args.command}")
    return 1

if __name__ == "__main__":
    raise SystemExit(main())
