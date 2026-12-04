# 设计系统 · 临床用血审核闭环系统

> 本文件是界面层的**唯一设计依据**。硬约束：`uis/UI_BASELINE.md`（医院信息系统视觉基线 v1）。
> 令牌真源：`tokens.css`（项目根）；组件层：`src/blood_audit/web/styles.css`；图标：`src/blood_audit/web/icons.svg`。

## 零、与自动生成稿的关系

`python3 ../cf_ui_ref.py --design-system -p "临床用血审核闭环系统" --query "hospital operations console dense table" --stack web --out .`
的自动产出保留在 `design-system/default/`（`MASTER.md` / `tokens.css` / `tokens.json`），作为**改写前的原始提案与溯源**。

该提案**不可直接使用**，按 UI_BASELINE 整体改写为 `tokens.css`，改写点与依据：

| 提案里的东西 | 处置 | 依据 |
|---|---|---|
| `--font-heading: Outfit` / `--font-body: "Work Sans"` + Google Fonts 外链 | 弃用，改中文系统字体栈 | UI_BASELINE 第二节「不引入需要联网加载的中文字体（院内网通常出不去）」；且 Outfit / Work Sans 无中文字形 |
| `--color-accent: #EA580C`（橙色 CTA） | 弃用 | 医疗告警语境下橙色易与「待确认」状态混读；语义四色不得挪用为装饰 |
| `--color-primary: #2563EB`（通用蓝） | 改为 `#0F5C6B` 机构深青 | UI_BASELINE 第四节「主色取机构识别色（多数医院是深青或深蓝）」 |
| `--color-destructive: #DC2626` | 改为 `#B42318` | UI_BASELINE 语义四色 danger |
| `--space-xs/sm/md/lg/xl/2xl/3xl` = 4/8/16/24/32/48/64 | 改为 `--space-1…--space-10` = 4/8/12/16/20/24/32/40 | UI_BASELINE 第三节 4 为基数、8 为主格 |
| 无字号阶梯 | 补 `--text-2xs…--text-3xl` 八级（rem） | UI_BASELINE 第二节字号阶梯，基数 14 |

## 一、三条不可谈判在本产品怎么落地

| 基线条款 | 在本产品的落地方式 | 落在哪个文件 |
|---|---|---|
| **令牌先行** | 颜色、字号、间距、圆角、阴影、动效时长全部走 CSS 自定义属性；组件层允许的裸值只有 `0`、`1px`、`-1px`、`100%` 与无单位数字 | `tokens.css` → `styles.css` |
| **一屏一个主角** | 受理台主屏唯一主角是「未闭环袋次总览表」；详情抽屉是它的附属，不做成两个同权重大卡片 | Phase 4 任务 3 的 `index.html` 布局 |
| **七态齐备** | 默认 / 悬停 / 按下 / 焦点可见 / 禁用 / 加载 / 空与错，逐控件有对应类与样式 | `styles.css` 第五至十一节 |

## 二、色彩令牌

### 2.1 中性层（先建中性色，再叠主色与语义色）

| 令牌 | 值 | 用途 |
|---|---|---|
| `--color-bg-page` | `#F7F8F8` | 页面背景，比纯白柔和，长时间看不刺眼 |
| `--color-bg-card` | `#FFFFFF` | 卡片背景，靠 hairline 与轻阴影分层，不靠大色块 |
| `--color-bg-subtle` | `#F2F4F5` | 表头底、行悬停底 |
| `--color-bg-sunken` | `#FBFCFC` | 空态区块底 |
| `--color-border` | `#E3E7EA` | 分隔线 1px |
| `--color-border-strong` | `#CFD6DA` | 表头下沿、输入框描边 |
| `--color-text` | `#1A1F24` | 主文字，不用纯黑 |
| `--color-text-muted` | `#5B6670` | 次要文字：说明、时间、来源 |
| `--color-text-placeholder` | `#98A2AC` | 仅 placeholder 与禁用态 |
| `--color-text-inverse` | `#FFFFFF` | 深底上的文字 |

### 2.2 主色（只一个）

| 令牌 | 值 | 用途 |
|---|---|---|
| `--color-primary` | `#0F5C6B` | 主按钮、选中态、关键数据；**不做大面积背景** |
| `--color-primary-hover` | `#0C4B58` | 主按钮悬停 |
| `--color-primary-active` | `#093D48` | 主按钮按下 |
| `--color-primary-soft` | `#E6F2F4` | 选中行底、主色标签底 |
| `--color-on-primary` | `#FFFFFF` | 主色底上的文字 |

### 2.3 语义四色（状态专用，不得挪用为装饰）

| 语义 | 实值 | 悬停 | 浅底 | 场景 |
|---|---|---|---|---|
| danger | `#B42318` | `#912018` | `#FEF3F2` | 违规、失败、必须处理（漏环超时、通道不可达） |
| warning | `#B54708` | `#933C06` | `#FFFAEB` | 待确认、临界（待裁定、剩余时限不足） |
| success | `#067647` | `#055E39` | `#ECFDF3` | 通过、已闭环 |
| info | `#175CD3` | `#1249AB` | `#EFF8FF` | 提示、说明 |

### 2.4 交互层

| 令牌 | 值 | 用途 |
|---|---|---|
| `--color-ring` | `#0F5C6B` | 焦点环 |
| `--color-selection` | `#E6F2F4` | 文本选中底 |
| `--color-transparent` | `transparent` | 幽灵按钮与默认边框的透明底 |
| `--color-overlay` | `rgba(26,31,36,.45)` | 模态遮罩 |

### 2.5 对比度实测（WCAG 2.2）

用相对亮度公式实算，不是目测：

| 组合 | 实测对比度 | 门槛 | 结论 |
|---|---|---|---|
| `#1A1F24` 正文 on `#FFFFFF` 卡片 | 16.60 : 1 | ≥ 4.5 | 通过 |
| `#1A1F24` 正文 on `#F7F8F8` 页面 | 15.60 : 1 | ≥ 4.5 | 通过 |
| `#5B6670` 次要文字 on `#FFFFFF` | 5.87 : 1 | ≥ 4.5 | 通过 |
| `#5B6670` 次要文字 on `#F7F8F8` | 5.51 : 1 | ≥ 4.5 | 通过 |
| `#0F5C6B` 主色文字 on `#FFFFFF` | 7.60 : 1 | ≥ 4.5 | 通过（白字压主色同为 7.60） |
| 四个语义色 on 各自浅底 | 5.20 ~ 6.05 : 1 | ≥ 4.5 | 通过 |
| `#98A2AC` 占位文字 on `#FFFFFF` | 2.59 : 1 | — | 占位文字不承载信息；表单 label 常驻、提示走 `--color-text-muted`，不靠占位符承载语义 |

### 2.6 颜色不得单独承载含义

环节状态必须「**颜色 + 图标 + 文字**」三重表达（WCAG 1.4.1）。红色一律表示危险，不得表示红涨绿跌。状态到徽章的映射见第九节。

## 三、字体与排版

### 3.1 字体族

| 令牌 | 值 | 用途 |
|---|---|---|
| `--font-sans` | `-apple-system, BlinkMacSystemFont, "PingFang SC", "HarmonyOS Sans SC", "Source Han Sans SC", "Microsoft YaHei", system-ui, sans-serif` | 全部正文与中文 |
| `--font-mono` | `ui-monospace, "SF Mono", Menlo, Consolas, monospace` | 袋号、申请单号、时间戳 |

**不联网加载字体**：院内网出不去，Windows 落到微软雅黑，Mac 落到苹方。

### 3.2 字号阶梯（界面密度高于内容站，基数 14）

| 令牌 | 值 | px 等值 | 用途 |
|---|---|---|---|
| `--text-2xs` | `0.6875rem` | 11px | 辅助标记、单位、来源坐标 |
| `--text-xs` | `0.75rem` | 12px | 表头、辅助说明、徽章 |
| `--text-sm` | `0.8125rem` | 13px | 表格正文、紧凑列表 |
| `--text-base` | `0.875rem` | 14px | 正文、表单、按钮 |
| `--text-lg` | `1rem` | 16px | 区块标题、强调正文 |
| `--text-xl` | `1.25rem` | 20px | 页面内小节标题 |
| `--text-2xl` | `1.625rem` | 26px | 页面主标题 |
| `--text-3xl` | `2rem` | 32px | 概览数字 |

**Web 端字号一律 rem**（尊重浏览器字号偏好，`cf_ui_ref.py --audit` 会查 `px` 字号）。
正文不小于 12px；字重只用 400 / 500 / 600，700 以上在中文里会糊。

### 3.3 行高、字重与数字对齐

| 令牌 | 值 | 用途 |
|---|---|---|
| `--leading-tight` | `1.25` | 标题 |
| `--leading-normal` | `1.5` | 正文 |
| `--leading-table` | `1.35` | 表格 |
| `--leading-number` | `1.1` | 数字卡片 |
| `--weight-regular` / `--weight-medium` / `--weight-semibold` | `400` / `500` / `600` | 正文 / 控件 / 标题 |

**数字对齐**：袋号、申请单号、剩余时限（mm:ss）、环节序号、计数、指标卡数字一律 `font-variant-numeric: tabular-nums` + `--font-mono`，数值列右对齐（类 `.num` 与 `.table .cell-num`）。
中文状态标签（「已接单」「待裁定」）用 `--font-sans` 常规字重，不套等宽。

## 四、间距与栅格

### 4.1 间距令牌（4 为基数，8 为主格）

| 令牌 | 值 | 用途 |
|---|---|---|
| `--space-1` | 4px | 图标与文字间距 |
| `--space-2` | 8px | 相邻控件、紧凑单元格 |
| `--space-3` | 12px | 表单行内间距 |
| `--space-4` | 16px | 卡片内边距、常规区块间距 |
| `--space-5` | 20px | 宽松卡片内边距、页面边距 |
| `--space-6` | 24px | 区块之间 |
| `--space-8` | 32px | 大区块之间 |
| `--space-10` | 40px | 页面顶部留白 |

### 4.2 布局尺寸

| 令牌 | 值 | 用途 |
|---|---|---|
| `--sidebar-width` | 240px | 左侧栏固定宽 |
| `--content-max` | 1280px | 内容区最大宽，居中 |
| `--drawer-width` | 480px | 详情抽屉 |
| `--row-height` | 36px | 标准表格行高 |
| `--row-height-compact` | 32px | 紧凑行高 |
| `--row-height-clickable` | 44px | 可点击行高 |
| `--thead-height` | 40px | 表头高 |
| `--control-height-sm` / `--control-height` / `--control-height-lg` | 32 / 36 / 44px | 按钮与输入框三档 |
| `--icon-size-sm` / `--icon-size` / `--icon-size-lg` | 14 / 16 / 20px | 图标三档 |
| `--col-truncate` | 180px | 表格长文本列截断宽度 |

### 4.3 表格规格（核查类产品的主界面）

- 表头 `position: sticky`，高度 `--thead-height`；
- 行悬停高亮用 `--color-bg-subtle`，选中态用 `--color-primary-soft`，两者可区分；
- 数值列右对齐 + `tabular-nums`；长文本截断 + `title`；
- 空态给文案与下一步动作，不给空白页；
- **超过 200 行必须分页或虚拟滚动**（受理台默认渲染「当前未闭环 + 最近 50 条」，历史走分页，每页 100 行）。

## 五、圆角与阴影

| 令牌 | 值 | 用途 |
|---|---|---|
| `--radius-sm` | 4px | 徽章、小控件 |
| `--radius-md` | 6px | 按钮、输入框 |
| `--radius-lg` | 8px | 卡片 |
| `--radius-xl` | 12px | 模态、抽屉 |
| `--radius-pill` | 999px | 胶囊 |
| `--shadow-card` | `0 1px 2px rgba(26,31,36,.06)` | 卡片 |
| `--shadow-raised` | `0 2px 8px rgba(26,31,36,.08)` | 浮层、吸顶条 |
| `--shadow-overlay` | `0 8px 24px rgba(26,31,36,.12)` | 抽屉、toast |
| `--shadow-modal` | `0 16px 48px rgba(26,31,36,.18)` | 模态 |
| `--shadow-focus` | `0 0 0 3px rgba(15,92,107,.18)` | 聚焦光晕 |

## 六、动效

| 令牌 | 值 | 用途 |
|---|---|---|
| `--dur-1` | 120ms | 按钮按下、勾选、状态徽章切换 |
| `--dur-2` | 180ms | 行悬停、展开、tooltip |
| `--dur-3` | 240ms | 面板、详情抽屉、弹窗、toast |
| `--dur-4` | 320ms | 页签与视图切换 |
| `--ease-enter` | `cubic-bezier(.2,.8,.2,1)` | 入场 |
| `--ease-exit` | `cubic-bezier(.4,0,1,1)` | 出场 |
| `--ease-move` | `ease-in-out` | 位移 |

**只动三处**（超过三处就是装饰）：一是新单进入受理台的淡入加 1px 上移（120ms）；二是详情抽屉进出（240ms，位移 16px，不超过 24px）；三是按钮按下 `translateY(1px)` 加阴影收紧（120ms）。
其余一律静态；**倒计时数字不做滚动动画**（交班时盯着看，动画只会碍眼）。
骨架屏是静态块加文字说明，不做无限循环的装饰动画（基线明令禁止无限循环动效）。

## 七、图标政策

| 规则 | 内容 |
|---|---|
| 图标库 | Lucide（ISC 许可），只取用到的 31 个图标，源码级 SVG 落在 `assets/lucide/` |
| 打包方式 | `scripts/build_icon_sprite.py` 合成 `src/blood_audit/web/icons.svg`（`<symbol>` 雪碧图），**不引 npm、不引 CDN、不外链** |
| 引用写法 | `<svg class="icon" aria-hidden="true"><use href="icons.svg#icon-clock"></use></svg>` |
| 尺寸 | `.icon` 16px、`.icon--sm` 14px、`.icon--lg` 20px，跟字号走 |
| 图标与文字 | 间距 `--space-1`（4px），用 `.icon-slot` 包裹 |
| 颜色 | `stroke="currentColor"`，跟随文字颜色，不单独给图标上色 |
| **禁令** | **emoji 不得作图标**（`cf_ui_ref.py --audit` 会查 `EMOJI_ICON`）。装饰性符号（U+2600 至 U+27BF）一律不进代码 |

雪碧图可离线重建：`python3 scripts/build_icon_sprite.py`；校验是否同步：`python3 scripts/build_icon_sprite.py --check`。

## 八、七态清单

每个可交互元素都要有这七态，少一态等于没做完（核查类产品的实际场景是「数据脏、网络抖、用户点错」）。

| 状态 | 表现 | 实现类 / 规则 |
|---|---|---|
| **默认** | 底色 `--color-bg-card`，描边 `--color-border-strong` | `.btn` / `.field__control` / `.table tbody td` |
| **悬停** | 底色转 `--color-bg-subtle`，过渡 `--dur-2` | `.btn:hover`、`.table tbody tr:hover td` |
| **按下** | `translateY(1px)` 加阴影收紧 | `.btn:active` |
| **焦点可见** | `outline: 2px solid var(--color-ring); outline-offset: 2px` | `:focus-visible`（**禁止 `outline:none` 了事**） |
| **禁用** | 文字 `--color-text-placeholder`，底 `--color-bg-subtle`，`cursor:not-allowed` | `.btn:disabled`、`.btn[aria-disabled="true"]` |
| **加载** | 主按钮转 `.btn--loading`（内容透明加旋转指示）；表格骨架行 `.skeleton-row` 配文案「正在取在途袋次」 | `.btn--loading`、`.skeleton-row` |
| **空 / 错** | `.state` 加 `.state--error`：图标、标题、说明、下一步动作 | `.state__icon` / `.state__title` / `.state__desc` / `.state__action` |

**空态文案**：「当前没有未闭环的用血单。新的用血申请到达时会自动出现在这里第一行。」加次要按钮「查看最近已闭环」。
**错态文案**：写清「错在哪、接下来怎么办」，并给出降级通道（转文件投递 / 联系信息科 / 补齐缺列），同时显示最后成功时间与失败次数。

## 九、状态语义映射（颜色 + 图标 + 文字）

| 业务状态 | 徽章 | 图标（`icons.svg` 内 id） | 文字 |
|---|---|---|---|
| 已闭环 | `badge--success` | `icon-circle-check` | 已闭环 |
| 在途 | `badge--info` | `icon-activity` | 在途 |
| 待认领 | `badge--neutral` | `icon-circle-dot` | 待认领 |
| 待确认 | `badge--warning` | `icon-circle-help` | 待确认 |
| 待裁定 | `badge--warning` | `icon-arrow-left-right` | 待裁定 |
| 漏环 / 超时 | `badge--danger` | `icon-alert-triangle` | 已超时 |
| 通道不可达 | `badge--danger` | `icon-wifi-off` | 通道不可达 |
| 已作废 | `badge--neutral` | `icon-circle-x` | 已作废 |

## 十、焦点可见与动效降级约定

### 10.1 焦点可见

```css
:focus-visible {
  outline: 2px solid var(--color-ring);
  outline-offset: 2px;
  border-radius: var(--radius-sm);
}
```

- 每个可交互元素都要有：`button`、`a`、`input`、`select`、`textarea`、`[tabindex]`；
- 焦点环与相邻色对比不低于 3:1（`#0F5C6B` on `#FFFFFF` = 7.60 : 1）；
- 键盘 Tab 顺序与视觉顺序一致；
- 页面顶部提供 `.skip-link` 跳过导航，回车后焦点落到主内容区。

### 10.2 动效降级

```css
@media (prefers-reduced-motion: reduce) {
  :root { --dur-1: 0ms; --dur-2: 0ms; --dur-3: 0ms; --dur-4: 0ms; }
  *, *::before, *::after {
    animation-duration: 0.01ms !important;
    animation-iteration-count: 1 !important;
    transition-duration: 0.01ms !important;
    scroll-behavior: auto !important;
  }
}
```

降级后**功能不丢**：新单仍以「顶部新增行加徽章更新」呈现，实时性靠 SSE 推送与角标数字，不靠动效。

## 十一、令牌使用纪律与自检

| 纪律 | 自检命令 | 期望 |
|---|---|---|
| 组件层无裸色值、无 px 字号 | `python3 scripts/check_tokens.py` | 退出码 0；输出「裸色值 0 处、px 字号 0 处」 |
| 图标雪碧图与源码同步 | `python3 scripts/build_icon_sprite.py --check` | `OK: 雪碧图与源码同步` |
| UI 体检 0 error | `python3 ../cf_ui_ref.py --audit blood-transfusion-audit` | 无 error |

**允许的裸值例外**（仅此几类）：`0`、`1px`、`-1px`、`100%`、无单位数字（如 `stroke-width: 2`）。
`transparent` 也已收进令牌 `--color-transparent`，组件层不得再直接写。

## 十二、偏离项与理由

| 偏离 | 理由 |
|---|---|
| **不提供深色模式** | 场景是院内白墙加白天高频值班，深色的对比与色觉风险大于收益；UI_BASELINE 要求深色走独立令牌，本轮不做即不做，不用「反相凑数」 |
| **不做移动端视口（390）** | 使用设备为输血科工作站、护士站瘦客户端与笔记本，无手持场景；截图只测 1440 / 1024 / 768 |
| **不引图表库** | 本产品主角是表格与环节时间线；仅有的两张条形图（环节漏环分布、时限分布）用纯 CSS 宽度百分比实现，导出的打印稿更可控 |
| **不设图表库主题层** | 同上；若后续确需时间序列趋势图，再评估 ECharts，届时须走 `<canvas>` 且保留导出按钮与精度说明 |

## 十三、待确认项

| 项 | 现状 | 待谁确认 |
|---|---|---|
| 主色 `#0F5C6B`（机构深青） | 已是 UI_BASELINE 认可的深青方向，对比度实测 7.60 : 1 | 输血科与信息科按院方视觉识别色最终确认（届时只改 `--color-primary` 一处） |

## 十四、文件清单

| 文件 | 职责 |
|---|---|
| `tokens.css` | 令牌真源（色彩 / 字体 / 间距 / 圆角 / 阴影 / 动效 / 布局尺寸 / 层级） |
| `src/blood_audit/web/styles.css` | 基础层与通用控件（重置、焦点、动效降级、按钮、徽章、卡片、表格、表单、三态、toast） |
| `src/blood_audit/web/icons.svg` | Lucide 内联雪碧图（31 个 `<symbol>`） |
| `src/blood_audit/web/index.html` | 受理台主屏骨架：在途袋次总览表（唯一主角）+ 九环节时间线 + 告警区 + 底部状态条 + 七态对照台（骨架自检区） |
| `assets/lucide/` | 图标源码与 ISC 许可 |
| `scripts/build_icon_sprite.py` | 雪碧图生成与同步校验 |
| `scripts/check_tokens.py` | 令牌纪律自检 |
| `scripts/capture_screenshots.py` | 起本地静态服务 + Playwright Chromium 真渲染采集截图 |
| `docs/design-system-specimen.html` | 令牌样张页：把真实令牌与真实样式层渲染出来，供截图取证 |
| `docs/screenshots/design-tokens-*.png` | 令牌样张、键盘焦点环、鼠标悬停态三张真实渲染截图 |
| `design-system/default/` | 自动生成提案（溯源留存，不直接使用） |

## 十五、样张与取证

令牌层不能只写在纸上。本项目的做法是把真实 `tokens.css` 与真实 `styles.css` 渲染成一张
**样张页**（`docs/design-system-specimen.html`），再用 Playwright Chromium 在本地 HTTP 上
真跑一遍并截图：

```bash
python3 scripts/capture_screenshots.py
```

产出三张真实渲染截图（不是设计稿，不是概念图）：

| 文件 | 证明什么 |
|---|---|
| `design-tokens-specimen.png` | 令牌真的生效：色彩、字号阶梯、按钮、状态徽章、在途袋次表、加载 / 空 / 错三态 |
| `design-tokens-focus-ring.png` | 焦点可见态真的画出来了（2px 实线 + 2px 偏移） |
| `design-tokens-hover-state.png` | 悬停态真的变色了（底色转 `--color-bg-subtle`） |

受理台主屏的真实截图（主屏满数据 / 空态 / 错态 / 加载态，1440 / 1024 / 768 三档）由
Phase 4 任务 48 用同一套采集流程补齐，**不与本节的样张混为一谈**。
