"""全系统错误码总表：一张表说清每个码是什么意思、该谁做什么。

错误码散在十几个模块里（受理三形态、环节状态机、责任路由、认领租约、
哨兵与升级、院内消息、写回四通道、服务层……）。分散登记的好处是**改一处
不牵动全局**；坏处是**现场只拿到一个码，查不出该找谁**。

本模块把十几张表**收口成一张**，但不复制内容：

* 含义与处置建议**只在原表里写一份**，总表按注册名引用（改文案改原表，
  总表跟着变）；
* 一个码只在**一张表**里登记——重复登记会让人不知道该听谁的，
  :func:`duplicate_codes` 把这种重复揪出来；
* 前端（``GET /api/error-codes``）、导出物（审核记录 xlsx）与 README 的
  「错误与降级」表**引用同一张总表**——文案改一处，三处一起改。

**码不能改，文案可以改**：改码等于把历史失败记录对不上账。
"""

from __future__ import annotations

import csv
import importlib
from pathlib import Path
from typing import Any, Mapping

__all__ = [
    "ALL_REGISTRY_SOURCES",
    "REGISTRY_LABELS",
    "central_error_table",
    "check_registry_consistency",
    "duplicate_codes",
    "lookup_error",
    "render_error_table_markdown",
    "write_error_table_csv",
]


#: 全系统错误码注册表：登记名 → （模块路径，表名）。
#:
#: 收录**每一个**登记了固定错误码的模块。任务 44 的失败路径清单只收了
#: 「有触发条件的那几条通道」，这里是**全量**——清单是清单，总表是总表。
ALL_REGISTRY_SOURCES: dict[str, tuple[str, str]] = {
    "ingest_registry": ("blood_audit.errors", "INGEST_ERROR_CODES"),
    "service_registry": ("blood_audit.errors", "SERVICE_ERROR_CODES"),
    "chain_registry": ("blood_audit.chain.machine", "CHAIN_ERROR_CODES"),
    "rule_registry": ("blood_audit.chain.rules", "RULE_ERROR_CODES"),
    "arbitration_registry": ("blood_audit.chain.arbitration", "ARBITRATION_CODES"),
    "adjudication_registry": ("blood_audit.chain.adjudication", "ADJUDICATION_CODES"),
    "route_registry": ("blood_audit.routing.dispatch", "ROUTE_ERROR_CODES"),
    "duty_registry": ("blood_audit.routing.duty", "DUTY_ERROR_CODES"),
    "lease_registry": ("blood_audit.routing.lease", "LEASE_ERROR_CODES"),
    "fallback_registry": ("blood_audit.routing.fallback", "FALLBACK_ERROR_CODES"),
    "sentinel_registry": ("blood_audit.sentinel.probe", "SENTINEL_ERROR_CODES"),
    "escalation_registry": ("blood_audit.sentinel.escalation", "ESCALATION_ERROR_CODES"),
    "notify_registry": ("blood_audit.sentinel.notify", "NOTIFY_ERROR_CODES"),
    "outbound_registry": ("blood_audit.outbound", "OUTBOUND_ERROR_CODES"),
    "writeback_registry": ("blood_audit.writeback.emr", "WRITEBACK_ERROR_CODES"),
    "pending_registry": ("blood_audit.writeback.queue", "PENDING_ERROR_CODES"),
    "reconcile_registry": ("blood_audit.writeback.reconcile", "RECONCILE_ERROR_CODES"),
    "alias_registry": ("blood_audit.ingest.fieldmap", "ALIAS_ERROR_CODES"),
    "file_row_registry": ("blood_audit.ingest.file_adapter", "FILE_ROW_ERROR_CODES"),
    "bedside_registry": ("blood_audit.ingest.bedside_chain", "BEDSIDE_ERROR_CODES"),
    "audit_registry": ("blood_audit.audit.chain_store", "AUDIT_ERROR_CODES"),
    "metrics_registry": ("blood_audit.metrics", "METRICS_ERROR_CODES"),
    "source_registry": ("blood_audit.synth.cohort", "SOURCE_ERROR_CODES"),
    "config_registry": ("blood_audit.config", "CONFIG_ERROR_CODES"),
}

#: 登记名 → 人读的名字（总表按这个分组）。
REGISTRY_LABELS: dict[str, str] = {
    "ingest_registry": "受理层（解码与通用）",
    "service_registry": "受理台服务层",
    "chain_registry": "环节状态机",
    "rule_registry": "判定层（拒判与不可判定）",
    "arbitration_registry": "跨段口径仲裁",
    "adjudication_registry": "人工裁定",
    "route_registry": "责任路由与派发",
    "duty_registry": "值班表与跨班交接",
    "lease_registry": "认领租约",
    "fallback_registry": "兜底路由与升级",
    "sentinel_registry": "通道存活探针",
    "escalation_registry": "三级升级链",
    "notify_registry": "院内消息告警通道",
    "outbound_registry": "出站通用层",
    "writeback_registry": "EMR 写回报文层",
    "pending_registry": "写回待办队列",
    "reconcile_registry": "写回对账通道",
    "alias_registry": "字段别名映射表",
    "file_row_registry": "床旁投递表行级取数",
    "bedside_registry": "床旁回传接链",
    "audit_registry": "只增不改的审计链",
    "metrics_registry": "运行指标",
    "source_registry": "公开数据来源探测",
    "config_registry": "配置与启动自检",
}


def _registry_tables(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> dict[str, dict[str, dict[str, str]]]:
    """把各模块登记的错误码表取回来。

    参数 ``tables`` 用于**注入替身表**——回归套件靠它验证重复登记与缺项
    检测真的有牙。
    """
    if tables is not None:
        return {name: dict(table) for name, table in tables.items()}
    collected: dict[str, dict[str, dict[str, str]]] = {}
    for name, (module_path, attribute) in ALL_REGISTRY_SOURCES.items():
        module = importlib.import_module(module_path)
        collected[name] = dict(getattr(module, attribute))
    return collected


def central_error_table(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> list[dict[str, str]]:
    """全系统错误码总表（按登记名分组，组内按码排序）。

    每行给：码 / 含义 / 处置建议 / 登记在哪张表 / 这张表叫什么。
    """
    registry = _registry_tables(tables)
    rows: list[dict[str, str]] = []
    for name in sorted(registry):
        table = registry[name]
        label = REGISTRY_LABELS.get(name, name)
        for code in sorted(table):
            item = table[code]
            rows.append(
                {
                    "code": code,
                    "含义": str(item.get("含义", "")),
                    "处置": str(item.get("处置", "")),
                    "登记处": name,
                    "登记表": label,
                }
            )
    return rows


def lookup_error(
    code: str,
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> dict[str, str] | None:
    """按码查一条：含义 + 处置建议 + 登记处。

    前端错态面板与导出物都走这里——**同一张表**，不各写一份文案。
    """
    if not code:
        return None
    registry = _registry_tables(tables)
    for name in sorted(registry):
        item = registry[name].get(code)
        if item is not None:
            return {
                "code": code,
                "含义": str(item.get("含义", "")),
                "处置": str(item.get("处置", "")),
                "登记处": name,
                "登记表": REGISTRY_LABELS.get(name, name),
            }
    return None


def duplicate_codes(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> list[str]:
    """同一个码在**多张表**里登记过——现场不知道该听谁的，这种要报出来。"""
    registry = _registry_tables(tables)
    seen: dict[str, list[str]] = {}
    for name, table in registry.items():
        for code in table:
            seen.setdefault(code, []).append(name)
    return sorted(code for code, names in seen.items() if len(names) > 1)


def check_registry_consistency(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> list[str]:
    """核对总表自身是否说得通，返回**问题说明**（空列表 = 没问题）。

    两类问题：

    * **同一个码在多张表里登记**——两处文案可能打架，现场不知听谁的；
    * **登记了却没写含义或处置建议**——拿到码也不知道下一步做什么。
    """
    registry = _registry_tables(tables)
    problems: list[str] = []
    for code in duplicate_codes(registry):
        names = [
            name for name in sorted(registry) if code in registry[name]
        ]
        problems.append(
            f"错误码 {code} 在多张表里登记过：{'、'.join(names)}；"
            "一个码只应在一张表里登记"
        )
    for name in sorted(registry):
        for code, item in sorted(registry[name].items()):
            if not str(item.get("含义", "")).strip():
                problems.append(f"错误码 {code}（{name}）没写含义")
            if not str(item.get("处置", "")).strip():
                problems.append(f"错误码 {code}（{name}）没写处置建议")
    return problems


def render_error_table_markdown(
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> str:
    """渲染成一张 Markdown 表（README 的「错误与降级」表与导出物共用）。"""
    rows = central_error_table(tables)
    lines: list[str] = []
    current = ""
    for row in rows:
        if row["登记处"] != current:
            current = row["登记处"]
            lines.append("")
            lines.append(f"### {row['登记表']}")
            lines.append("")
            lines.append("| 错误码 | 含义 | 处置建议 |")
            lines.append("|---|---|---|")
        lines.append(f"| `{row['code']}` | {row['含义']} | {row['处置']} |")
    return "\n".join(lines).strip() + "\n"


def write_error_table_csv(
    path: Path | str,
    tables: Mapping[str, Mapping[str, Mapping[str, str]]] | None = None,
) -> Path:
    """把总表落成 CSV（导出物附件，供信息科对号入座）。"""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = central_error_table(tables)
    with target.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(
            handle, fieldnames=["code", "含义", "处置", "登记处", "登记表"]
        )
        writer.writeheader()
        writer.writerows(rows)
    return target


def error_code_payload() -> dict[str, Any]:
    """给接口用的载荷：总表 + 重复登记 + 一致性问题。

    前端拿这份载荷渲染错态面板的「处置建议」，**不自己在前端硬编码文案**。
    """
    tables = _registry_tables()
    return {
        "codes": central_error_table(tables),
        "duplicate_codes": duplicate_codes(tables),
        "problems": check_registry_consistency(tables),
        "count": len(central_error_table(tables)),
    }
