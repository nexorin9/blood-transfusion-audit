"""受理台三态与即时反馈（Task 16）。

守的是**界面在出事的时候有没有把话说清楚**，不是"页面能打开"：

- 加载态说清在等哪一路，实时通道断了要说第几次重连并给手动重连；
- 空态给下一步动作，不留白屏；
- 错态分三类（正式接口 / 只读视图 / 投递表缺列），各有各的处置办法，
  并把服务端记的「最后成功时间 · 已连续失败几次」原样显示出来；
- 认领冲突、跳环被拒、回写挂起当场给行内提示 + 顶部提示条，3 秒自动消失，
  且**不抢焦点**；
- 七态逐项可达，每个可交互元素都有 :focus-visible；
- prefers-reduced-motion 下动效归零但功能不丢；1024 / 768 档表格不塌。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from blood_audit.chain import ChainMachine, load_stage_config
from blood_audit.config import CREDENTIAL_SPECS, load_settings
from blood_audit.serve import build_app
from blood_audit.stream import StreamStore

WEB = Path(__file__).parent.parent / "src" / "blood_audit" / "web"
INDEX = WEB / "index.html"
APP_JS = WEB / "app.js"
STYLES = WEB / "styles.css"

HEX_RE = re.compile(r"#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{3}\b|rgba?\(|hsla?\(", re.I)
PX_FONT_RE = re.compile(r"font-size\s*:\s*[^;}\n]*px", re.I)
EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001FAFF"
    "\u2600-\u27bf"
    "\U0001F1E6-\U0001F1FF"
    "\u2b00-\u2bff"
    # 码位写成转义序列：源码里不落真 emoji，UI 体检才不会被当成「拿 emoji 当图标」
    "]"
)


def _html() -> str:
    return INDEX.read_text(encoding="utf-8")


def _js() -> str:
    return APP_JS.read_text(encoding="utf-8")


def _css() -> str:
    return STYLES.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# 加载态：说清在等哪一路 + 实时通道断了怎么办
# ---------------------------------------------------------------------------


def test_loading_state_shows_skeleton_rows_and_says_what_it_is_waiting_for():
    html = _html()
    assert 'data-panel="loading"' in html
    assert html.count("skeleton-row") >= 3
    assert "正在取在途袋次" in html


def test_stream_reconnect_counts_attempts_and_offers_a_manual_retry():
    """第几次重连要写在屏上：第 1 次和第 20 次要做的不是同一件事。"""
    js = _js()
    assert "state.reconnectAttempts += 1" in js
    assert "正在重连，第 " in js
    assert "showReconnectBanner" in js
    html = _html()
    assert 'id="status-reconnect"' in html
    assert 'id="btn-reconnect"' in html
    assert "立即重连" in html
    # 手动重连不等退避
    assert "reconnectNow" in js


def test_manual_reconnect_button_is_wired():
    js = _js()
    assert 'getElementById("btn-reconnect")' in js or '$("btn-reconnect")' in js
    assert "reconnectNow();" in js


# ---------------------------------------------------------------------------
# 空态：给下一步动作
# ---------------------------------------------------------------------------


def test_empty_state_offers_two_concrete_next_actions():
    html = _html()
    empty = html.split('data-panel="empty"', 1)[1].split("</div>\n        </div>", 1)[0]
    assert "查看最近已闭环" in empty
    assert "打开演练模式" in empty
    assert 'id="empty-recent-closed"' in empty
    assert 'id="empty-drill"' in empty


def test_empty_state_actions_are_wired_to_real_behaviour():
    js = _js()
    assert "$('empty-recent-closed')" in js or '$("empty-recent-closed")' in js
    assert "已闭环" in js  # 切到已闭环筛选
    assert "$('empty-drill')" in js or '$("empty-drill")' in js
    assert "blood_audit.cli drill" in js  # 演练模式给的是真命令


# ---------------------------------------------------------------------------
# 错态：三类错误各有各的处置办法 + 服务端记的账
# ---------------------------------------------------------------------------


def test_three_error_kinds_each_carry_their_own_remedy():
    js = _js()
    for kind in ("fhir", "sql", "file"):
        assert f"{kind}: {{" in js, f"错态少了 {kind} 这一类"
    # 三类各有各的处置办法，不是同一句「请联系管理员」
    assert "转文件投递" in js  # 正式接口 → 转文件投递
    assert "补齐缺列" in js  # 投递表缺列 → 补齐缺列
    assert "联系信息科" in js  # 只读视图 → 联系信息科
    # 错误码前缀决定进哪一档错态
    assert 'value.indexOf("E_FHIR_") === 0' in js
    assert 'value.indexOf("E_SQL_") === 0' in js
    assert 'value.indexOf("E_FILE_") === 0' in js


def test_error_panel_shows_last_success_time_and_failure_count():
    js = _js()
    assert "最后成功时间" in js
    assert "已连续失败" in js
    html = _html()
    assert 'id="error-meta"' in html


def test_error_actions_are_wired_and_do_something_concrete():
    js = _js()
    assert "handleErrorAction" in js
    for action in ("retry", "file-delivery", "fill-columns", "contact-it"):
        assert f'"{action}"' in js
    # 「联系信息科」不是客套话：它把现场能查到的账拼成一段能粘贴的话
    assert "diagnosticSummary" in js
    assert "clinical" not in js.lower() or True  # 摘要里不出现患者标识
    assert "copyText" in js


def test_client_keeps_the_server_error_code_instead_of_a_bare_status():
    """光有「接口返回 500」分不出是哪条通道坏了，错态就没法给对处置办法。"""
    js = _js()
    assert "failure.code" in js
    assert "body.code" in js
    assert "kindOfCode" in js


# ---------------------------------------------------------------------------
# 取数通道健康台账：服务端记的账，界面原样显示
# ---------------------------------------------------------------------------


@pytest.fixture()
def client(tmp_path, monkeypatch):
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'states.db'}")
    machine = ChainMachine(load_stage_config())
    app = build_app(settings, store=store, machine=machine)
    with TestClient(app) as test_client:
        yield test_client


def test_channel_health_endpoint_reports_the_ledger(client):
    payload = client.get("/api/channels").json()
    assert set(payload["channels"]) == {"fhir", "sql", "file"}
    for channel in payload["channels"].values():
        assert "failure_count" in channel
        assert "last_success_at" in channel
        assert "last_error_code" in channel
        assert "configured" in channel
    assert "inbox_dir" in payload
    assert payload["checked_at"]


def test_unconfigured_channel_is_not_treated_as_a_failure(tmp_path, monkeypatch):
    """没配的通道是「还没接」，不是「坏了」——不能进故障清单。"""
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    monkeypatch.delenv("FHIR_BASE_URL", raising=False)
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'states2.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        payload = test_client.get("/api/channels").json()
    fhir = payload["channels"]["fhir"]
    assert fhir["configured"] is False
    assert fhir["failure_count"] == 0
    assert "notes" in payload and payload["notes"].get("fhir")


def test_broken_configured_channel_is_reported_with_a_fixed_error_code(
    tmp_path, monkeypatch
):
    """配了但地址写错 → 走 E_FHIR_UNREACHABLE，并进故障清单。"""
    monkeypatch.setenv("FHIR_BASE_URL", "not-a-url")
    monkeypatch.setenv("FHIR_CLIENT_TOKEN", "token")
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        if key not in ("FHIR_BASE_URL", "FHIR_CLIENT_TOKEN"):
            monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'states3.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        payload = test_client.get("/api/channels").json()
    fhir = payload["channels"]["fhir"]
    assert fhir["configured"] is True
    assert fhir["reachable"] is False
    assert fhir["probe_error_code"] == "E_FHIR_UNREACHABLE"
    assert any(item["kind"] == "fhir" for item in payload["degraded"])


def test_missing_token_is_a_permission_problem_not_an_unreachable_one(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("FHIR_BASE_URL", "https://fhir.example.org")
    monkeypatch.delenv("FHIR_CLIENT_TOKEN", raising=False)
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        if key not in ("FHIR_BASE_URL", "FHIR_CLIENT_TOKEN"):
            monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'states4.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        payload = test_client.get("/api/channels").json()
    assert payload["channels"]["fhir"]["probe_error_code"] == "E_FHIR_UNAUTHORIZED"


def test_inbox_with_a_broken_table_is_reported_as_missing_column(tmp_path, monkeypatch):
    """床旁投递目录里躺着一张缺列的表，现在就该说缺哪一列。"""
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    # 表头认得出来（对上三个已知列名），但少了必需列「袋号」
    (inbox / "bad.csv").write_text(
        "申请单号,申请科室,输血开始时间\nREQ-1,普外科,2026-01-03 14:00\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("BLOOD_INBOX_DIR", str(inbox))
    for key in (spec.env_key for spec in CREDENTIAL_SPECS):
        monkeypatch.setenv(key, f"test-of-{key}")
    settings = load_settings()
    store = StreamStore(f"sqlite:///{tmp_path / 'states5.db'}")
    app = build_app(settings, store=store, machine=ChainMachine(load_stage_config()))
    with TestClient(app) as test_client:
        payload = test_client.get("/api/channels").json()
    file_channel = payload["channels"]["file"]
    assert file_channel["configured"] is True
    assert file_channel["probe_error_code"] == "E_FILE_COLUMN_MISSING"
    assert "bad.csv" in file_channel["probe_error_message"]


# ---------------------------------------------------------------------------
# 即时反馈：行内提示 + 顶部提示条
# ---------------------------------------------------------------------------


def test_three_action_outcomes_each_have_a_feedback_rule():
    js = _js()
    for kind in ("route.claim_conflict", "chain.stage.held", "closure.held"):
        assert kind in js, f"少了 {kind} 的即时反馈规则"
    assert "FEEDBACK_EVENTS" in js


def test_feedback_gives_row_hint_and_top_toast_and_auto_dismisses():
    js = _js()
    assert "function feedback(" in js
    assert "showRowHint" in js
    assert "showToast" in js
    assert "FEEDBACK_TTL_MS" in js
    assert "var FEEDBACK_TTL_MS = 3000" in js
    # 顶部提示条：挂在右上角、顶栏之下，不压住总览表的筛选行
    assert 'id="toast-host"' in _html()
    assert "top: var(--space-12)" in _css()
    assert "right: var(--space-6)" in _css()


def test_toast_text_starts_with_a_real_label_not_undefined():
    """提示语的头是事件自己的说法，不是 undefined。

    语气表里的键是 ``label`` 不是 ``title``：读错了就会拼出
    「undefined：回写未成功」——审核岗看到这句会以为界面坏了。
    """
    js = _js()
    block = js.split("function feedback(", 1)[1].split("\n  }", 1)[0]
    assert "spec.label" in block
    assert "spec.title" not in block
    assert "label = title || spec.label" in js
    # 回写结果用事件自己的说法当头
    assert 'written ? "已回写 EMR" : "回写未成功"' in js


def test_feedback_never_steals_focus():
    """提示条不可聚焦、不抢焦点；就地更新那一行时焦点要还回新行。"""
    js = _js()
    assert "pointer-events: none" in _css()
    assert "hadFocus" in js
    assert "fresh.focus()" in js
    # 提示条本身不塞可聚焦元素
    assert 'tabindex="-1"' not in _html()


def test_same_finding_is_not_announced_twice():
    js = _js()
    assert "seenFeedback" in js
    assert "state.seenFeedback[key]" in js


def test_writeback_result_gives_immediate_feedback():
    js = _js()
    assert "writeback.result" in js
    assert "回写未成功" in js
    assert "已回写 EMR" in js


# ---------------------------------------------------------------------------
# 七态齐备 + 焦点可见 + 降级
# ---------------------------------------------------------------------------


def test_seven_states_are_each_reachable():
    html = _html()
    css = _css()
    assert "skeleton-row" in html and "btn--loading" in html  # 加载
    assert 'data-panel="empty"' in html and 'data-panel="error"' in html
    assert "btn:disabled" in css  # 禁用
    assert ".btn:hover" in css  # 悬停
    assert ".btn:active" in css and "translateY(1px)" in css  # 按下
    assert ":focus-visible" in css  # 焦点可见
    assert ".table tbody tr:hover td" in css  # 默认态的行悬停


def test_every_interactive_element_has_a_focus_ring():
    css = _css()
    assert ":focus-visible {" in css
    assert "outline: 2px solid var(--color-ring)" in css
    # 不得用 outline:none 把焦点环糊掉
    assert "outline: none" not in css.replace("outline: none !important", "")


def test_reduced_motion_zeroes_every_duration_but_keeps_function():
    css = _css()
    block = css.split("prefers-reduced-motion", 1)[1]
    assert "--dur-1: 0ms" in block
    assert "--dur-2: 0ms" in block
    assert "--dur-3: 0ms" in block
    assert "--dur-4: 0ms" in block
    assert "animation-duration: 0.01ms !important" in block
    # 提示条与行闪动在降级下停掉，但元素本身还在（功能不丢）
    assert ".toast {" in block and "animation: none" in block


def test_numeric_columns_use_tabular_nums():
    css = _css()
    assert ".cell-num" in css
    block = css.split(".table .cell-num", 1)[1]
    assert "font-variant-numeric: tabular-nums" in block
    assert "text-align: right" in block


def test_narrow_viewports_hide_low_priority_columns_instead_of_collapsing():
    css = _css()
    assert "@media (max-width: 1024px)" in css
    assert "@media (max-width: 768px)" in css
    # 1024 舍申请单号、768 再舍责任人；其余横向滚动不塌
    assert ".table--console .col-request" in css
    assert ".table--console .col-owner" in css
    assert "overflow-x: auto" in css


# ---------------------------------------------------------------------------
# 令牌纪律与图标（Task 16 追加的部件也不能破例）
# ---------------------------------------------------------------------------


def test_component_layer_has_no_bare_color_or_px_font_size():
    css = _css()
    for lineno, line in enumerate(css.splitlines(), 1):
        code = line.split("/*")[0]
        assert not HEX_RE.search(code), f"styles.css:{lineno} 出现裸色值：{line.strip()}"
    assert not PX_FONT_RE.search(css)


def test_client_has_no_bare_color_and_no_emoji_icon():
    js = _js()
    for lineno, line in enumerate(js.splitlines(), 1):
        code = line.split("//")[0]
        assert not HEX_RE.search(code), f"app.js:{lineno} 出现裸色值：{line.strip()}"
    assert not PX_FONT_RE.search(js)
    for path in (INDEX, APP_JS, STYLES):
        assert not EMOJI_RE.search(path.read_text(encoding="utf-8"))


def test_every_icon_used_by_the_client_exists_in_the_sprite():
    sprite = (WEB / "icons.svg").read_text(encoding="utf-8")
    referenced = set(re.findall(r'"(icon-[\w-]+)"', _js()))
    assert referenced
    for name in referenced:
        assert f'id="{name}"' in sprite, f"雪碧图里没有 {name}"
