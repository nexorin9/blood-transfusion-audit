"""受理台主屏骨架回归：结构、七态、令牌纪律、图标引用。

断言的是**可核对的界面事实**，不是"页面能打开"：

- 三个区块（总览表 / 环节时间线 / 告警）都在，且总览表是唯一主角；
- 七种状态在页面里各自有对应元素，空态与错态带下一步动作；
- 组件层没有裸色值与 px 字号（不依赖 scripts/check_tokens.py，独立复算一遍）；
- 每个 <use> 引用的图标 id 在雪碧图里真实存在（防止引用不存在的图标）。
"""

from __future__ import annotations

import re
from pathlib import Path

WEB = Path(__file__).parent.parent / "src" / "blood_audit" / "web"
INDEX = WEB / "index.html"
STYLES = WEB / "styles.css"
SPRITE = WEB / "icons.svg"

HEX_RE = re.compile(r"#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{3}\b|rgba?\(", re.I)
PX_FONT_RE = re.compile(r"font-size\s*:\s*[^;}\n]*px", re.I)
# 装饰性符号区段。这里必须全用转义写法：直接把区段端点字符写进源码，
# 源码本身就成了 emoji 命中（cf_ui_ref.py --audit 会把测试文件也扫一遍）。
EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001FAFF"
    "\u2600-\u27bf"
    "\U0001F1E6-\U0001F1FF"
    "\u2b00-\u2bff"
    "]"
)


def _html() -> str:
    return INDEX.read_text(encoding="utf-8")


def _css() -> str:
    return STYLES.read_text(encoding="utf-8")


def test_three_regions_exist_and_overview_table_is_the_protagonist():
    html = _html()
    # 总览表在 DOM 里排在时间线与告警之前，是一屏的主角
    assert html.index("table--console") < html.index("timeline")
    assert html.index("timeline") < html.index("alerts")
    # 侧栏是附属：时间线与告警同属 console__side
    assert 'class="console__side"' in html
    assert "card--table" in html


def test_overview_table_has_seven_columns_with_sticky_header_and_pager():
    html = _html()
    header = html.split("<thead>", 1)[1].split("</thead>", 1)[0]
    assert header.count("<th ") == 7
    for column in ("袋号", "申请单号", "当前环节", "责任人", "剩余时限", "状态", "动作"):
        assert column in header
    css = _css()
    assert "position: sticky" in css
    assert "table-scroll" in css
    assert "pager" in html and "上一页" in html and "下一页" in html


def test_seven_states_each_have_a_corresponding_element():
    html = _html()
    css = _css()
    # 默认：普通表格行与普通按钮
    # tbody 带 id（客户端按 id 填行），因此这里认前缀而不是完整标签
    assert "<tbody" in html and 'class="btn btn--sm btn--ghost"' in html
    # 悬停：行悬停底色与按钮悬停
    assert ".table tbody tr:hover td" in css
    assert ".btn:hover" in css
    # 按下：位移 1px
    assert ".btn:active" in css and "translateY(1px)" in css
    # 焦点可见：2px 实线焦点环，不得用 outline:none 糊掉
    assert ":focus-visible" in css
    assert "outline: 2px solid var(--color-ring)" in css
    assert "outline: none" not in css.replace("outline: none !important", "")
    # 禁用：按钮禁用态 + 禁用行
    assert "disabled" in html and ".btn:disabled" in css
    # 加载：骨架行与转圈按钮
    assert "skeleton-row" in html and "btn--loading" in html
    # 空态与错态：各有面板与 state 结构
    assert 'data-panel="empty"' in html and 'data-panel="error"' in html
    assert 'class="state"' in html and "state--error" in html


def test_empty_and_error_states_give_next_action():
    html = _html()
    empty = html.split('data-panel="empty"', 1)[1].split("</div>\n        </div>", 1)[0]
    assert "当前没有未闭环的用血单" in empty
    assert "查看最近已闭环" in empty  # 下一步动作
    assert "打开演练模式" in empty  # 下一步动作
    error = html.split('data-panel="error"', 1)[1]
    # 错态由脚本按错误分类渲染（正式接口 / 只读视图 / 投递表缺列各有各的
    # 处置办法），静态部分只留兜底文案与三个挂载点。
    assert 'id="error-title"' in error
    assert 'id="error-detail"' in error
    assert 'id="error-meta"' in error
    assert 'id="error-actions"' in error
    assert "data-error-action" in error  # 处置办法按钮
    assert "最后" in html or "失败" in html  # 最后成功时间 / 失败次数


def test_reduced_motion_downgrades_motion():
    css = _css()
    assert "prefers-reduced-motion" in css
    block = css.split("prefers-reduced-motion", 1)[1]
    assert "--dur-1: 0ms" in block


def test_component_layer_has_no_bare_color_or_px_font_size():
    css = _css()
    body = css.split("*/", 1)[1] if "*/" in css else css
    for lineno, line in enumerate(css.splitlines(), 1):
        code = line.split("/*")[0]
        assert not HEX_RE.search(code), f"styles.css:{lineno} 出现裸色值：{line.strip()}"
    assert not PX_FONT_RE.search(css)
    assert body  # 样式主体非空


def test_no_emoji_used_as_icon():
    for path in (INDEX, STYLES):
        text = path.read_text(encoding="utf-8")
        assert not EMOJI_RE.search(text), f"{path.name} 出现 emoji 图标"


def test_every_icon_reference_exists_in_the_sprite():
    html = _html()
    sprite = SPRITE.read_text(encoding="utf-8")
    referenced = set(re.findall(r'href="icons\.svg#(icon-[\w-]+)"', html))
    assert referenced, "页面里应当引用本地图标雪碧图"
    for name in referenced:
        assert f'id="{name}"' in sprite, f"雪碧图里没有 {name}"


def test_tokens_are_the_only_source_of_color():
    css = _css()
    assert "@import" in css and "tokens.css" in css
    # 组件层不得自定义属性里塞裸色值（令牌层在 tokens.css）
    for match in re.findall(r"--[\w-]+\s*:\s*([^;]+);", css):
        assert not HEX_RE.search(match), f"组件层自定义属性出现裸色值：{match.strip()}"
