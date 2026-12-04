"""M1 配置层：凭据位、启动自检与"源码里不留硬编码"。

自检的价值在排障现场：信息科第一句往往是「它自己知道哪儿错了吗」。因此这里
断言的是**缺哪几项、该从哪个系统取**这两件事，而不是"配置能读出来"。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from blood_audit.config import (
    CREDENTIAL_SPECS,
    ConfigError,
    check_report_text,
    enforce_ready,
    load_settings,
    self_check,
)

SRC = Path(__file__).parent.parent / "src" / "blood_audit"

#: 任务要求的八个凭据位
EXPECTED_KEYS = (
    "FHIR_BASE_URL",
    "FHIR_CLIENT_TOKEN",
    "BLOOD_DB_DSN",
    "BLOOD_DB_USER",
    "BLOOD_DB_PASSWORD",
    "EMR_BASE_URL",
    "EMR_API_TOKEN",
    "WECOM_WEBHOOK",
)

#: 每个键该去哪个系统取（缺凭据时必须能说出来）
EXPECTED_SOURCES = {
    "FHIR_BASE_URL": "FHIR",
    "FHIR_CLIENT_TOKEN": "FHIR",
    "BLOOD_DB_DSN": "台账库",
    "BLOOD_DB_USER": "台账库",
    "BLOOD_DB_PASSWORD": "台账库",
    "EMR_BASE_URL": "病历",
    "EMR_API_TOKEN": "病历",
    "WECOM_WEBHOOK": "消息",
}


def _full_env() -> dict[str, str]:
    return {key: f"value-of-{key}" for key in EXPECTED_KEYS}


def test_eight_credential_slots_are_registered():
    assert tuple(spec.env_key for spec in CREDENTIAL_SPECS) == EXPECTED_KEYS


def test_missing_credentials_block_startup_and_name_the_source_system():
    settings = load_settings(env={})
    report = self_check(settings)
    assert report.ok is False
    assert {spec.env_key for spec in report.missing} == set(EXPECTED_KEYS)

    text = check_report_text(report)
    for key in EXPECTED_KEYS:
        assert key in text
        assert EXPECTED_SOURCES[key] in text  # 缺哪项、该从哪个系统取
    assert "拒绝启动" in text


def test_enforce_ready_raises_with_the_same_report():
    with pytest.raises(ConfigError) as excinfo:
        enforce_ready(load_settings(env={}))
    message = str(excinfo.value)
    assert "缺 8 项必填凭据" in message
    assert "WECOM_WEBHOOK" in message


def test_all_credentials_present_passes_the_check():
    report = self_check(load_settings(env=_full_env()))
    assert report.ok is True
    assert report.missing == []
    assert "配置自检通过" in check_report_text(report)


def test_degraded_mode_starts_with_file_drop_only_but_says_so():
    settings = load_settings(env={"BLOOD_START_MODE": "degraded"})
    report = self_check(settings)
    assert report.ok is True
    assert set(EXPECTED_KEYS) <= {spec.env_key for spec in report.warnings}
    assert any("降级" in note for note in report.notes)


def test_missing_salt_is_reported_as_warning_not_failure():
    settings = load_settings(env=_full_env())
    report = self_check(settings)
    assert report.ok is True
    assert "BLOOD_REF_SALT" in {spec.env_key for spec in report.warnings}
    assert any("BLOOD_REF_SALT" in note for note in report.notes)


def test_env_example_lists_every_key_and_stays_empty():
    example = SRC / ".env.example"
    assert example.exists()
    text = example.read_text(encoding="utf-8")
    for key in EXPECTED_KEYS:
        assert key in text
        # 样例里必须是空值，不能带任何示例口令
        assert re.search(rf"^{key}=\s*$", text, re.MULTILINE), f"{key} 不是空值"


def test_cli_selfcheck_lists_missing_credentials(capsys, monkeypatch):
    """运维通道上的自检：退出码 2 + 逐项点名。"""
    from blood_audit.cli import main

    for key in EXPECTED_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("BLOOD_REF_SALT", raising=False)
    monkeypatch.setenv("BLOOD_START_MODE", "full")

    assert main(["selfcheck"]) == 2
    out = capsys.readouterr().out
    assert "拒绝启动" in out
    assert "WECOM_WEBHOOK" in out


def test_no_credential_literal_in_source():
    """源码里不许出现 `KEY = "真实值"` 这样的硬编码。"""
    offenders: list[str] = []
    for path in SRC.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        for key in EXPECTED_KEYS + ("BLOOD_REF_SALT",):
            if re.search(rf'"{key}"\s*[:=]\s*"[^"]+"', text):
                offenders.append(f"{path.name}: {key}")
            if re.search(rf"'{key}'\s*[:=]\s*'[^']+'", text):
                offenders.append(f"{path.name}: {key}")
        # 常见的"顺手写死"形态
        if re.search(r"(password|token|secret)\s*=\s*[\"'][^\"']{6,}[\"']", text, re.I):
            offenders.append(f"{path.name}: 疑似明文口令")
    assert offenders == []
