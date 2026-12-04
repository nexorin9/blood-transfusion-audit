"""结构化日志：统一 JSON 行格式，一条事件一行。

排障现场最贵的一句话是「它自己知道哪儿错了吗」。本模块给一个能直接回答
这句话的日志：**一行一个 JSON 对象**，字段固定，机器读得懂、人 grep 也
看得懂。

**行格式**::

    {"ts":"2026-12-04 07:31:02.481","level":"INFO","module":"ingest",
     "event":"ingest.accepted","bag_no":"BT-2026-0003","request_id":"req-8f2c"}

字段口径：

======================  ====================================================
``ts``                  事件发生时刻（毫秒精度，``YYYY-MM-DD HH:MM:SS.mmm``）
``level``               ``DEBUG`` / ``INFO`` / ``WARNING`` / ``ERROR``
``module``              事件发生在哪个模块（``ingest`` / ``chain`` / …）
``event``               事件名，点号分层（``chain.stage.advanced``）
``bag_no``              袋号（**脱敏后的坐标**，不含患者标识）
``request_id``          一次请求的追踪号，串起同一次受理的多条日志
======================  ====================================================

**两道防线，缺一不可**：

1. **字段白名单**（:data:`blood_audit.ingest.redact.LOG_FIELD_WHITELIST`）——
   白名单外的字段一律不落盘。加字段要显式开口子，新增字段默认「不落」。
2. **值过脱敏器**——落盘前每个值都过一遍 :class:`~blood_audit.ingest.redact.Redactor`，
   登记过的患者姓名与住院号在自由文本里换成占位符。

**日志写不进去也要看得见**：路径不可写时 :meth:`StructuredLogger.log` 返回
一条带 ``level=ERROR`` 的记录（落不到盘，但调用方拿得到），**不抛异常**——
日志失败不该把业务链路带崩。
"""

from __future__ import annotations

import json
import os
import threading
from collections import deque
from pathlib import Path
from typing import Any, Mapping

from .ingest.redact import current_redactor

__all__ = [
    "DEFAULT_LOG_PATH",
    "LOG_LEVELS",
    "LOG_PATH_ENV",
    "StructuredLogger",
    "configure_logging",
    "get_logger",
    "log_path_from_env",
    "reset_logging",
]

#: 日志级别，从低到高。低于设定级别的记录不落盘。
LOG_LEVELS: tuple[str, ...] = ("DEBUG", "INFO", "WARNING", "ERROR")

#: 日志路径的环境变量名。**不写死路径**：院内 systemd 与容器挂的目录不一样。
LOG_PATH_ENV = "BLOOD_LOG_PATH"

#: 缺省日志路径（相对工作目录）。
DEFAULT_LOG_PATH = Path("logs/blood-audit.jsonl")

#: 进程内保留的最近若干条记录。给界面「最近日志」与回归套件用——
#: 排障时不用先找到文件才能看刚才发生了什么。
_MEMORY_RECORDS = 200

#: 模块级配置（路径 + 级别 + 是否落盘）。
_LOCK = threading.Lock()
_CONFIG: dict[str, Any] = {"path": None, "level": "INFO", "enabled": True}


def log_path_from_env(env: Mapping[str, str] | None = None) -> Path:
    """从环境变量取日志路径；没设置就用缺省路径。"""
    source = os.environ if env is None else env
    raw = (source.get(LOG_PATH_ENV) or "").strip()
    return Path(raw) if raw else DEFAULT_LOG_PATH


def configure_logging(
    *,
    path: Path | str | None = None,
    level: str = "INFO",
    enabled: bool = True,
) -> Path:
    """配置进程内的日志出口，返回实际使用的日志路径。

    ``path=None`` 时按 :func:`log_path_from_env` 取（环境变量 → 缺省路径）。
    ``enabled=False`` 用来在测试里彻底关掉落盘——但**记录仍然返回**，
    断言照样能查字段。
    """
    target = Path(path) if path is not None else log_path_from_env()
    normalized = (level or "INFO").upper()
    if normalized not in LOG_LEVELS:
        normalized = "INFO"
    with _LOCK:
        _CONFIG["path"] = target
        _CONFIG["level"] = normalized
        _CONFIG["enabled"] = bool(enabled)
    return target


def reset_logging() -> None:
    """把日志配置复位（回归套件用）。"""
    with _LOCK:
        _CONFIG["path"] = None
        _CONFIG["level"] = "INFO"
        _CONFIG["enabled"] = True


class StructuredLogger:
    """一支模块 logger：写 JSON 行到同一个日志文件。

    不引第三方日志库——JSON 行格式就那么几行字段，自己写反而更可控：
    **落盘前每一行都过一次脱敏器**，且写失败不会把业务链路带崩。
    """

    def __init__(
        self,
        module: str,
        *,
        path: Path | str | None = None,
        level: str = "INFO",
        enabled: bool | None = None,
    ) -> None:
        self.module = module
        self._path_override = Path(path) if path is not None else None
        normalized = (level or "INFO").upper()
        self.level = normalized if normalized in LOG_LEVELS else "INFO"
        self._enabled_override = enabled
        #: 最近若干条记录（内存里，不落盘也能查）
        self.records: deque[dict[str, Any]] = deque(maxlen=_MEMORY_RECORDS)

    # -- 配置 -------------------------------------------------------------

    @property
    def path(self) -> Path:
        if self._path_override is not None:
            return self._path_override
        with _LOCK:
            configured = _CONFIG["path"]
        return Path(configured) if configured is not None else log_path_from_env()

    @property
    def enabled(self) -> bool:
        if self._enabled_override is not None:
            return self._enabled_override
        with _LOCK:
            return bool(_CONFIG["enabled"])

    def _should_log(self, level: str) -> bool:
        try:
            threshold = LOG_LEVELS.index(self.level)
        except ValueError:  # pragma: no cover - 级别已被规范化
            threshold = 1
        try:
            current = LOG_LEVELS.index(level)
        except ValueError:
            current = 1
        return current >= threshold

    # -- 记录 -------------------------------------------------------------

    def log(self, event: str, *, level: str = "INFO", **fields: Any) -> dict[str, Any]:
        """记一条事件，返回写下去的那条记录。

        字段走白名单、值过脱敏器；**写盘失败不抛异常**——返回一条
        ``level=ERROR`` 的记录让调用方看得见「这条没记上」。
        """
        normalized = (level or "INFO").upper()
        if normalized not in LOG_LEVELS:
            normalized = "INFO"
        if not self._should_log(normalized):
            # 级别不够：仍然返回一条记录（调用方拿得到），只是不落盘。
            return self._build(event, normalized, **fields)

        record = self._build(event, normalized, **fields)
        self.records.append(record)
        if not self.enabled:
            return record

        target = self.path
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
        except OSError as exc:
            failure = dict(record)
            failure["level"] = "ERROR"
            failure["event"] = "log.write_failed"
            failure["message"] = f"日志落盘失败：{exc}"
            failure["path"] = str(target)
            self.records.append(failure)
            return failure
        return record

    def _build(self, event: str, level: str, **fields: Any) -> dict[str, Any]:
        """按白名单拼记录（还没写盘）。值统一过脱敏器。"""
        redactor = current_redactor()
        payload = dict(fields)
        payload["level"] = level
        payload["module"] = self.module
        record = redactor.log_record(event, **payload)
        return record

    # -- 级别快捷方式 ------------------------------------------------------

    def debug(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.log(event, level="DEBUG", **fields)

    def info(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.log(event, level="INFO", **fields)

    def warning(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.log(event, level="WARNING", **fields)

    def error(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.log(event, level="ERROR", **fields)

    def exception(self, event: str, exc: BaseException, **fields: Any) -> dict[str, Any]:
        """记一条异常。

        **不打印堆栈、不带原始报文**——堆栈里可能带着原始报文，回显先过
        脱敏器（:func:`blood_audit.ingest.redact.scrub_exception`）。
        """
        from .ingest.redact import scrub_exception

        payload = dict(fields)
        payload["message"] = scrub_exception(exc)
        payload["code"] = getattr(exc, "code", "")
        return self.log(event, level="ERROR", **payload)


def get_logger(module: str) -> StructuredLogger:
    """取一支模块 logger（走进程级配置）。"""
    return StructuredLogger(module)
