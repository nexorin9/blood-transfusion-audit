/* ============================================================================
 * app.js —— 输血科受理台主屏
 * ----------------------------------------------------------------------------
 * 主路径：受理台接口 → 在途袋次总览表 → 点一条袋次 → 九环节时间线 + 原文依据。
 *
 * 三条硬纪律：
 *   1. 界面只消费**脱敏后**的数据。接口返回体里本来就没有患者姓名与住院号，
 *      前端也不做任何"补全患者信息"的动作——只在需要人工核对时显示袋号与
 *      脱敏 patient_ref。
 *   2. 事件到达**就地更新**对应行，不整页刷新、不丢滚动位置与选中行。
 *   3. 样式一律走 tokens.css 的变量（见 styles.css），本文件不写任何色值、
 *      不写 px 字号，图标用 Lucide 内联雪碧图，emoji 不作图标。
 * ========================================================================== */

(function () {
  "use strict";

  /* --- 接口 ------------------------------------------------------------- */
  var API = {
    chains: "/api/chains",
    chain: "/api/chains/",
    stages: "/api/stages",
    channels: "/api/channels",
    pending: "/api/writeback/pending",
    errorCodes: "/api/error-codes",
    events: "/events",
    stream: "/events/stream",
  };

  /* 事件类型：与后端 stream/events.py 的 STREAM_EVENT_KINDS 一一对应 */
  var EVENT_KINDS = [
    "request.accepted",
    "stage.advanced",
    "missed.ring",
    "sentinel.triggered",
    "sentinel.switched",
    "sentinel.recovered",
    "sentinel.escalation",
    "writeback.result",
    "claim.lease_expired",
    "route.fallback_attempt",
    "route.fallback_dispatched",
    "route.fallback_escalated",
    "arbitration.requested",
    "arbitration.resolved",
    "arbitration.applied",
    "admission.rejected",
  ];

  var PAGE_SIZE = 100;
  var RECONNECT_DELAY_MS = 3000;
  var HINT_TTL_MS = 3000;
  /* 行内提示与顶部提示条一起 3 秒自动消失：提示是「刚刚发生的事」，
     留在屏上久了就成了噪声，看的人反而不知道哪条是新的。 */
  var FEEDBACK_TTL_MS = 3000;
  /* 筛选输入的防抖：每敲一个字就问一次服务端，键盘手会被请求淹没。
     300 毫秒是「停下来想一下」与「不等」之间的折中。 */
  var FILTER_DEBOUNCE_MS = 300;
  /* 剩余时限区间的预设档位：界面上给的是「15 分钟内」这种说法，
     透给服务端的是区间（分钟）——下限 = 还剩至少 N 分钟，
     上限 = 还剩至多 N 分钟。 */
  var REMAINING_PRESETS = {
    "": { min: null, max: null },
    "15": { min: null, max: 15 },
    "30": { min: null, max: 30 },
    "60": { min: null, max: 60 },
    "120": { min: 120, max: null },
    overdue: { min: null, max: 0 },
  };
  /* 排序方式：与后端 console_query.SORT_ORDERS 一一对应。 */
  var SORT_LABELS = {
    remaining: "按剩余时限（最紧急在上）",
    requested_at: "按申请时间（先申请先处理）",
  };
  /* 状态取值：与后端 console_query.CONSOLE_STATUSES 一一对应。
     地址栏里带来一个不认识的状态时直接丢掉，不拿它去问服务端。 */
  var CONSOLE_STATUSES = [
    "待认领",
    "在途",
    "待确认",
    "已挂起",
    "已超时",
    "不良反应",
    "已闭环",
    "已作废",
  ];
  var SOURCE_LABELS = {
    file: "床旁投递表",
    sql: "只读视图",
    fhir: "正式接口",
    manual: "手工登记",
  };

  /* --- 错态分类 ---------------------------------------------------------
   * 三条取数形态各有各的毛病，也各有各的处置办法：正式接口挂了可以转文件
   * 投递，只读视图连不上要信息科重发只读账号，投递表缺列得让床旁把列补齐。
   * 一律写成「通用错误 + 让用户自己判断」等于把活推回给现场。
   */
  var ERROR_KINDS = {
    fhir: {
      title: "正式接口连不上",
      lead: "院内 FHIR 服务器取不到用血申请，本轮受理已改走其它通道。",
      actions: [
        { label: "转文件投递", action: "file-delivery", primary: true },
        { label: "联系信息科", action: "contact-it", primary: false },
      ],
    },
    sql: {
      title: "只读视图连不上",
      lead: "输血科台账库的只读账号取不到数，多半是账号被回收或口令过期。",
      actions: [
        { label: "转文件投递", action: "file-delivery", primary: true },
        { label: "联系信息科", action: "contact-it", primary: false },
      ],
    },
    file: {
      title: "投递表缺列，受理不了",
      lead: "床旁投递表少了一列必填字段，这一批表现在进不来。",
      actions: [
        { label: "补齐缺列", action: "fill-columns", primary: true },
        { label: "联系信息科", action: "contact-it", primary: false },
      ],
    },
    service: {
      title: "受理台接口不可达",
      lead: "受理台服务没响应，取数与实时通道都断了。",
      actions: [
        { label: "重试", action: "retry", primary: true },
        { label: "联系信息科", action: "contact-it", primary: false },
      ],
    },
  };

  /* 提示条的四种语气：颜色 + 图标 + 文案三重表达，不靠颜色单独承载含义 */
  var FEEDBACK_TONES = {
    info: { icon: "icon-circle-help", label: "提示" },
    success: { icon: "icon-circle-check", label: "已完成" },
    warning: { icon: "icon-alert-triangle", label: "被拒" },
    danger: { icon: "icon-circle-x", label: "失败" },
  };

  /* 链上事件里需要当场提示的三类：claim 冲突、跳环被拒、回写挂起。
   * 这三种都会「回传的人以为自己已经做完了」，不提示就会以为链在往前走。 */
  var FEEDBACK_EVENTS = {
    "route.claim_conflict": {
      tone: "warning",
      title: "认领冲突",
      message: "这一棒已被他人领走，本次不再重复派出",
    },
    "chain.stage.held": {
      tone: "warning",
      title: "环节被卡住",
      message: "环节被卡住，需人工确认后才能往下走",
    },
    "closure.held": {
      tone: "danger",
      title: "回写未成功",
      message: "回写未成功，链挂在当前环节待回写",
    },
  };

  /* --- 运行状态 --------------------------------------------------------- */
  var state = {
    chains: [],
    filtered: [],
    stages: [],
    alerts: [],
    page: 1,
    pages: 1,
    total: 0,
    pageSize: PAGE_SIZE,
    selected: "",
    lastSeq: 0,
    lastSuccess: null,
    /* 筛选条件在地址栏里可分享：审核岗把「普外科 + 30 分钟内」的链接发给
       同事，同事打开看到的就该是同一批袋次，而不是全院在途。 */
    filters: { q: "", dept: "", state: "", remaining: "", sort: "remaining" },
    /* 筛选输入的防抖计时器 */
    filterTimer: null,
    source: null,
    reconnectTimer: null,
    /* 取数通道健康台账（服务端记账，不是浏览器数的） */
    channels: null,
    /* 实时通道断线重连次数：第几次要写在屏上，现场才知道是不是一直连不上 */
    reconnectAttempts: 0,
    /* 已经提示过的链上事件序号：同一件事不提示第二遍 */
    seenFeedback: {},
    /* 当前错态的分类与细节 */
    errorKind: "service",
    errorDetail: null,
    /* 全系统错误码总表（服务端登记，前端只引用）：码 → 含义 + 处置建议。
       错态面板上那句「下一步该做什么」从这里取，前端不另写一份文案——
       两处文案打架时，现场按哪份做都说不清。 */
    errorCodes: {},
  };

  /* --- 小工具 ----------------------------------------------------------- */

  function $(id) {
    return document.getElementById(id);
  }

  function el(tag, className, text) {
    var node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null && text !== "") {
      node.textContent = String(text);
    }
    return node;
  }

  function icon(name, extraClass) {
    var svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("class", "icon icon--sm" + (extraClass ? " " + extraClass : ""));
    svg.setAttribute("aria-hidden", "true");
    var use = document.createElementNS("http://www.w3.org/2000/svg", "use");
    use.setAttribute("href", "icons.svg#" + name);
    svg.appendChild(use);
    return svg;
  }

  function pad2(value) {
    return value < 10 ? "0" + value : String(value);
  }

  function clockOf(iso) {
    if (!iso) {
      return "—";
    }
    var text = String(iso);
    return text.length >= 16 ? text.slice(5, 16) : text;
  }

  function nowText() {
    var now = new Date();
    return (
      pad2(now.getHours()) + ":" + pad2(now.getMinutes()) + ":" + pad2(now.getSeconds())
    );
  }

  /* 剩余时限：正数 mm:ss，负数 -mm:ss（已超时），没有时限给破折号 */
  function formatRemaining(seconds) {
    if (seconds === null || seconds === undefined) {
      return "—";
    }
    var value = Math.floor(Math.abs(seconds));
    var minutes = Math.floor(value / 60);
    var rest = value % 60;
    return (seconds < 0 ? "-" : "") + pad2(minutes) + ":" + pad2(rest);
  }

  function overdueText(seconds) {
    if (seconds === null || seconds === undefined || seconds >= 0) {
      return "";
    }
    var minutes = Math.floor(Math.abs(seconds) / 60);
    return minutes >= 60
      ? "逾期 " + Math.floor(minutes / 60) + " 小时 " + (minutes % 60) + " 分"
      : "逾期 " + minutes + " 分钟";
  }

  /* --- 状态归类 --------------------------------------------------------- */
  /* 总览表的"状态"列是一眼看出卡在哪里的地方：先看终态，再看超时，
     再看是否在等人工确认。 */
  function statusOf(chain) {
    var state_ = String(chain.state || "");
    if (state_ === "已闭环") {
      return { key: "已闭环", label: "已闭环", badge: "badge--success", icon: "icon-circle-check" };
    }
    if (state_ === "已作废") {
      return { key: "已作废", label: "已作废", badge: "badge--neutral", icon: "icon-x" };
    }
    if (state_ === "不良反应处置中") {
      return { key: "不良反应", label: "不良反应处置中", badge: "badge--danger", icon: "icon-shield-alert" };
    }
    /* 已挂起排在超时之前：这一环卡在「血库与床旁两套记录对不上」，要做的
       事是**去裁**，不是去催——剩下的时限在剩余时限列里照样标红。 */
    if (arbitrationState(chain)) {
      return { key: "已挂起", label: "已挂起", badge: "badge--warning", icon: "icon-scale" };
    }
    var remaining = chain.remaining_seconds;
    if (typeof remaining === "number" && remaining < 0) {
      return { key: "已超时", label: "已超时", badge: "badge--danger", icon: "icon-alert-triangle" };
    }
    if (state_ === "待确认") {
      return { key: "待确认", label: "待确认", badge: "badge--warning", icon: "icon-circle-help" };
    }
    if (state_ === "申请") {
      return { key: "待认领", label: "待认领", badge: "badge--neutral", icon: "icon-circle-dot" };
    }
    return { key: "在途", label: "在途", badge: "badge--info", icon: "icon-activity" };
  }

  function ownerLabel(chain) {
    if (chain.responsible) {
      return chain.responsible;
    }
    if (chain.responsible_dept) {
      return chain.responsible_dept;
    }
    return "—";
  }

  /* --- 待裁定 -----------------------------------------------------------
   * 血库与床旁两套记录对不上时，系统**不替人挑一边**：这一环停在原地，
   * 总览上标黄，写清「哪一条对不上、等哪个科室裁」。审核岗一眼就知道该
   * 催谁，而不是看到一个光秃秃的「在途」。
   */
  function arbitrationState(chain) {
    var state = chain && chain.arbitration;
    if (!state || typeof state !== "object" || !state.pending) {
      return null;
    }
    return state;
  }

  function arbitrationNote(chain) {
    var state = arbitrationState(chain);
    if (!state) {
      return "";
    }
    var items = state.items || [];
    if (!items.length) {
      return "待裁定";
    }
    var parts = [];
    items.forEach(function (item) {
      var who = item.responsible_dept || "责任科室";
      parts.push((item.label || item.field_name || "口径不一致") + " · 等" + who + "裁");
    });
    return parts.join("；");
  }

  /* --- 兜底状态 --------------------------------------------------------- */
  /* 这一环找不到当班人时，产品不是把人派给旁岗，而是按阶梯逐跳找人：本科室
     备份人 → 同一梯队其他班次 → 输血科值班岗。找的过程要**看得见**——
     「已试几跳、已经等了多久、有没有升级」写在状态列里，审核岗一眼知道
     该催谁，而不是只看到一个光秃秃的「待认领」。 */
  function fallbackState(chain) {
    var fb = chain && chain.fallback;
    if (!fb || typeof fb !== "object") {
      return null;
    }
    var hops = Number(fb.attempted_hops || 0);
    if (!hops) {
      return null;
    }
    return fb;
  }

  function fallbackNote(chain) {
    var fb = fallbackState(chain);
    if (!fb) {
      return "";
    }
    var parts = [];
    var hops = Number(fb.attempted_hops || 0);
    parts.push("兜底 " + hops + " 跳");
    var waited = Number(fb.waiting_seconds || 0);
    if (waited > 0) {
      parts.push("已等 " + formatDuration(waited));
    }
    if (fb.escalation_required) {
      parts.push("已升级");
    }
    return parts.join(" · ");
  }

  function formatDuration(seconds) {
    var minutes = Math.floor(seconds / 60);
    if (minutes < 60) {
      return minutes + " 分 " + (seconds % 60) + " 秒";
    }
    return Math.floor(minutes / 60) + " 小时 " + (minutes % 60) + " 分";
  }

  /* 详情抽屉里的哨兵提示：通道不可达时给最后成功时间与失败次数。
     审核岗问「这条卡了多久」时，不用再去翻事件链。 */
  function renderSentinelNotice(summary) {
    var box = $("sentinel-notice");
    var text = $("sentinel-notice-text");
    if (!box || !text) {
      return;
    }
    var state = summary && summary.sentinel;
    if (!state || typeof state !== "object" || String(state.status || "") !== "触发") {
      box.hidden = true;
      text.textContent = "";
      return;
    }
    var parts = [];
    parts.push("通道不可达：" + (state.channel_id || "责任通道"));
    if (state.stage) {
      parts.push("卡在「" + state.stage + "」");
    }
    var failures = Number(state.failure_count || 0);
    if (failures) {
      parts.push("已连续失败 " + failures + " 次");
    }
    parts.push(
      "最后成功 " + (state.last_success_at ? clockOf(state.last_success_at) : "—")
    );
    if (state.switched_to && state.switched_to.staff_id) {
      parts.push(
        "已切给 " + (state.switched_to.dept || "") + "·" + state.switched_to.staff_id
      );
    }
    text.textContent = parts.join(" · ");
    box.hidden = false;
  }

  /* --- 失联哨兵 ---------------------------------------------------------
   * 责任通道或床旁回传通道联不上时，这条链在总览上**标红**：屏上不能还写着
   * 「正常」——正常着的时候，下一班的人根本不会想到去翻台账。
   * 徽标只说「通道不可达」，细节（最后成功时间、连续失败次数）在详情抽屉里。
   */
  function sentinelState(chain) {
    var state = chain && chain.sentinel;
    if (!state || typeof state !== "object") {
      return null;
    }
    if (String(state.status || "") !== "触发") {
      return null;
    }
    return state;
  }

  function sentinelNote(chain) {
    var state = sentinelState(chain);
    if (!state) {
      return "";
    }
    var parts = [];
    parts.push(state.channel_id || "通道不可达");
    var failures = Number(state.failure_count || 0);
    if (failures) {
      parts.push("连续失败 " + failures + " 次");
    }
    if (state.last_success_at) {
      parts.push("最后成功 " + clockOf(state.last_success_at));
    }
    return parts.join(" · ");
  }

  /* --- 视图态（加载 / 空 / 错 / 有数据） ------------------------------- */

  function setView(view) {
    var card = document.querySelector(".card--table");
    if (!card) {
      return;
    }
    card.setAttribute("data-view", view);
    var panels = card.querySelectorAll("[data-panel]");
    for (var i = 0; i < panels.length; i += 1) {
      panels[i].hidden = panels[i].getAttribute("data-panel") !== view;
    }
  }

  /* --- 错态：分类 → 文案 → 可执行处置办法 ----------------------------- */

  /* 错误码 → 错态分类。后端的错误码表（errors.py）是唯一真源，
     前端只按前缀归类，不另编一套含义。 */
  function kindOfCode(code) {
    var value = String(code || "");
    if (value.indexOf("E_FHIR_") === 0) {
      return "fhir";
    }
    if (value.indexOf("E_SQL_") === 0) {
      return "sql";
    }
    if (value.indexOf("E_FILE_") === 0) {
      return "file";
    }
    return "service";
  }

  /* 通道形态 → 错态分类（通道台账里的 kind 与错误码前缀不是一回事） */
  function kindOfChannel(channelKind) {
    if (channelKind === "fhir") {
      return "fhir";
    }
    if (channelKind === "sql") {
      return "sql";
    }
    if (channelKind === "file") {
      return "file";
    }
    return "service";
  }

  function renderError(kind, detail) {
    var spec = ERROR_KINDS[kind] || ERROR_KINDS.service;
    state.errorKind = kind;
    state.errorDetail = detail || {};
    var title = $("error-title");
    if (title) {
      title.textContent = spec.title;
    }
    var desc = $("error-detail");
    if (desc) {
      var lines = [spec.lead];
      if (detail && detail.message) {
        lines.push(detail.message);
      }
      if (detail && detail.code) {
        lines.push("错误码 " + detail.code);
        /* 处置建议从服务端登记的错误码总表取（同一张表，前端不另写文案） */
        var entry = state.errorCodes[detail.code];
        if (entry) {
          if (entry.含义) {
            lines.push(entry.含义);
          }
          if (entry.处置) {
            lines.push("怎么办：" + entry.处置);
          }
        }
      }
      desc.textContent = lines.join(" ");
    }
    var meta = $("error-meta");
    if (meta) {
      meta.textContent =
        "最后成功时间 " +
        (detail && detail.last_success_at ? detail.last_success_at : "—") +
        " · 已连续失败 " +
        (detail && typeof detail.failure_count === "number" ? detail.failure_count : 0) +
        " 次";
    }
    var actions = $("error-actions");
    if (actions) {
      actions.innerHTML = "";
      spec.actions.forEach(function (item) {
        var button = el(
          "button",
          "btn btn--sm " + (item.primary ? "btn--primary" : "btn--ghost"),
          item.label
        );
        button.type = "button";
        button.setAttribute("data-error-action", item.action);
        actions.appendChild(button);
      });
    }
    setView("error");
  }

  function showError(error) {
    var code = error && error.code ? error.code : "";
    var kind = kindOfCode(code);
    var detail = {
      code: code,
      message: error && error.message ? error.message : String(error || "未知错误"),
      value: (error && error.value) || "",
      expected: (error && error.expected) || "",
      last_success_at: state.lastSuccess ? nowText() : null,
      failure_count: state.channelFailures || 0,
    };
    renderError(kind, detail);
  }

  /* --- 取数通道健康台账 -------------------------------------------------
   * 「最后成功时间」与「已连续失败 N 次」是**服务端记的账**：浏览器数出来的
   * 次数一刷新就没了，也没法跟排障时的运行摘要对上。
   */
  /* --- 写回待办（欠着的写回） -------------------------------------------
   * 写回失败若只是记一笔日志，这条链就永远欠着一次写回，而链已经走到输后
   * 管理、屏上看着「快闭环了」——审核岗看不出它欠账。底栏这一栏把欠账摊
   * 开：欠了几笔、最久欠了多久、有几笔已经等人工处理。
   */
  function loadPending() {
    return getJSON(API.pending)
      .then(function (payload) {
        applyPendingBacklog(payload);
      })
      .catch(function () {
        var node = $("status-writeback-text");
        if (node) {
          node.textContent = "写回积压：未知";
        }
      });
  }

  function applyPendingBacklog(payload) {
    if (!payload) {
      return;
    }
    var node = $("status-writeback-text");
    if (!node) {
      return;
    }
    var depth = payload.depth || 0;
    var manual = payload.manual_depth || 0;
    var failed = payload.failed_depth || 0;
    var wait = payload.oldest_wait_seconds || 0;
    if (depth === 0 && manual === 0 && failed === 0) {
      node.textContent = "写回积压：无";
      return;
    }
    var parts = ["写回积压 " + depth + " 笔"];
    if (manual) {
      parts.push("待人工 " + manual + " 笔");
    }
    if (failed) {
      parts.push("待改报文 " + failed + " 笔");
    }
    if (wait > 0) {
      parts.push("最久 " + Math.floor(wait / 60) + " 分钟");
    }
    node.textContent = parts.join(" · ");
  }

  /* 全系统错误码总表：错态面板上的「怎么办」从这里取。
     拿不到也不影响受理台干活——只是错态少一句处置建议。 */
  function loadErrorCodes() {
    return getJSON(API.errorCodes)
      .then(function (payload) {
        var rows = (payload && payload.codes) || [];
        var table = {};
        rows.forEach(function (row) {
          if (row && row.code) {
            table[row.code] = row;
          }
        });
        state.errorCodes = table;
      })
      .catch(function () {
        state.errorCodes = {};
      });
  }

  function loadChannels() {
    return getJSON(API.channels)
      .then(function (payload) {
        state.channels = payload || null;
        applyChannelHealth(payload);
      })
      .catch(function () {
        /* 台账拿不到不代表通道坏了——只把健康那栏写成「未知」 */
        var node = $("status-health");
        if (node) {
          node.textContent = "取数通道：未知";
        }
      });
  }

  function applyChannelHealth(payload) {
    if (!payload) {
      return;
    }
    var channels = payload.channels || {};
    var active = payload.active || "";
    var degraded = payload.degraded || [];
    var notes = payload.notes || {};
    var labels = payload.labels || SOURCE_LABELS;
    var broken = null;
    degraded.forEach(function (channel) {
      if (channel.kind === active || !broken) {
        broken = channel;
      }
    });
    state.channelFailures = broken ? broken.failure_count : 0;

    var node = $("status-health");
    if (node) {
      if (!active) {
        node.textContent = "取数通道：无可用通道";
      } else if (broken && broken.kind === active) {
        node.textContent = "取数通道：" + (labels[active] || active) + "不可用";
      } else if (degraded.length) {
        var names = degraded
          .map(function (channel) {
            return labels[channel.kind] || channel.kind;
          })
          .join("、");
        node.textContent = "取数通道：" + (labels[active] || active) + "（" + names + "不可用）";
      } else {
        node.textContent = "取数通道：" + (labels[active] || active);
      }
    }

    /* 只有「当前在用的那条通道」坏了才挡屏。没启用的通道不是故障——
       刚装好的机器上正式接口没配是常态，挡屏只会让人以为台子坏了。 */
    if (!active || (broken && broken.kind === active)) {
      var channel = broken || { kind: "service" };
      var code = channel.probe_error_code || channel.last_error_code || "";
      renderError(kindOfChannel(channel.kind), {
        code: code,
        message:
          channel.probe_error_message ||
          channel.last_error_message ||
          (notes[channel.kind] || ""),
        last_success_at: channel.last_success_at || null,
        failure_count: channel.failure_count || 0,
      });
    }
  }

  /* --- 取数 ------------------------------------------------------------- */

  /* 接口报错时把**后端给的错误码**带出来：光有「接口返回 500」，
     前端分不出是正式接口挂了还是只读视图连不上，错态就没法给对处置办法。 */
  function getJSON(url) {
    return fetch(url, { headers: { Accept: "application/json" } }).then(function (res) {
      if (!res.ok) {
        return res
          .json()
          .catch(function () {
            return null;
          })
          .then(function (body) {
            var failure = new Error(
              (body && body.message) || "接口返回 " + res.status
            );
            failure.code = (body && body.code) || "E_HTTP_" + res.status;
            failure.status = res.status;
            failure.fieldPath = (body && body.field_path) || "";
            failure.value = (body && body.value) || "";
            failure.expected = (body && body.expected) || "";
            throw failure;
          });
      }
      return res.json();
    });
  }

  function loadStages() {
    return getJSON(API.stages)
      .then(function (payload) {
        state.stages = (payload && payload.stages) || [];
        var foot = $("timeline-foot");
        if (foot && payload && payload.version) {
          foot.textContent =
            "环节清单按配置版本 " + payload.version + " 渲染（九环节 + 作废与不良反应两条旁路）。";
        }
      })
      .catch(function () {
        /* 环节配置拿不到时，时间线退回用链上已有的节点渲染 */
        state.stages = [];
      });
  }

  function loadChains(options) {
    var opts = options || {};
    if (!opts.silent) {
      setView("loading");
    }
    return getJSON(API.chains + "?" + buildQuery())
      .then(function (payload) {
        state.chains = (payload && payload.chains) || [];
        state.total = payload && isNumber(payload.total) ? payload.total : state.chains.length;
        state.pages = payload && isNumber(payload.pages) ? payload.pages : 1;
        state.page = payload && isNumber(payload.page) ? payload.page : state.page;
        state.lastSuccess = new Date();
        updateStatusBar();
        populateDeptFilter();
        applyFilters();
        render();
        if (state.chains.length === 0) {
          setView("empty");
        } else {
          setView("data");
        }
        applyEmptyStateContext();
        syncUrl();
        /* 取数成功后顺手刷新通道台账与写回积压：失败次数、最后成功时间与
           欠账条数就是这时候变的 */
        loadChannels();
        loadPending();
      })
      .catch(function (error) {
        showError(error);
      });
  }

  /* 空态要说清是「今天没有用血单」还是「筛得太窄」——两件事的下一步动作
     完全不一样：前者去催床旁投递，后者去放宽筛选。 */
  function applyEmptyStateContext() {
    var title = $("empty-title");
    var desc = $("empty-desc");
    var filtered = hasActiveFilter();
    if (title) {
      title.textContent = filtered
        ? "当前筛选条件下没有袋次"
        : "当前没有未闭环的用血单";
    }
    if (desc) {
      desc.textContent = filtered
        ? "把状态、科室或时限放宽一点就能看到在途袋次；地址栏里带着筛选条件，发给同事看到的也是同一批。"
        : "新的用血申请到达时会自动出现在这里第一行。床旁投递表丢进 data/inbox/ 也会立即受理。";
    }
  }

  function hasActiveFilter() {
    return Boolean(
      state.filters.q ||
        state.filters.dept ||
        state.filters.state ||
        state.filters.remaining
    );
  }

  function loadRecentEvents() {
    return getJSON(API.events + "?after=0&limit=200")
      .then(function (payload) {
        var events = (payload && payload.events) || [];
        events.forEach(function (event) {
          if (typeof event.seq === "number" && event.seq > state.lastSeq) {
            state.lastSeq = event.seq;
          }
        });
        state.alerts = [];
        events.forEach(function (event) {
          collectAlert(event);
        });
        renderAlerts();
        updateStatusBar();
      })
      .catch(function () {
        /* 事件补发拿不到不影响总览表，退化成只看链状态 */
      });
  }

  /* --- 筛选 -------------------------------------------------------------
   * 筛选、排序、分页在**服务端**做（口径只有一份，见 console_query.py）；
   * 浏览器这一侧保留一份**同口径**的判断，用来处理「事件到达后这一行还
   * 该不该留在屏上」——服务端返回的是筛选前的一页，事件把某一行改成
   * 不再符合筛选条件时，这一行要当场走掉，而不是留在屏上骗人。
   */

  /* 地址栏 → 筛选条件。分享链接的人与收到链接的人看到同一批袋次。 */
  function readFiltersFromUrl() {
    var params = new URLSearchParams(window.location.search || "");
    var status = params.get("status") || "";
    var remaining = params.get("remaining") || "";
    state.filters.q = params.get("q") || "";
    state.filters.dept = params.get("dept") || "";
    /* 不认识的状态与档位直接丢掉：地址栏是人手改的，改错了不该让整屏报错 */
    state.filters.state = CONSOLE_STATUSES.indexOf(status) >= 0 ? status : "";
    state.filters.remaining =
      Object.prototype.hasOwnProperty.call(REMAINING_PRESETS, remaining) ? remaining : "";
    state.filters.sort = params.get("sort") === "requested_at" ? "requested_at" : "remaining";
    var page = parseInt(params.get("page") || "1", 10);
    state.page = page > 0 ? page : 1;
    applyControls();
  }

  /* 筛选条件 → 地址栏。用 replaceState：不往浏览器历史里塞一堆记录，
     审核岗按「后退」想回到上一个袋次，而不是回到上一次改筛选。 */
  function syncUrl() {
    if (!window.history || !window.history.replaceState) {
      return;
    }
    var query = buildQuery();
    var url = window.location.pathname + (query ? "?" + query : "");
    window.history.replaceState(null, "", url);
  }

  /* 筛选条件 → 查询串（透给服务端的那一份）。 */
  function buildQuery() {
    var filters = state.filters;
    var params = [];
    if (filters.q) {
      params.push("q=" + encodeURIComponent(filters.q));
    }
    if (filters.dept) {
      params.push("dept=" + encodeURIComponent(filters.dept));
    }
    if (filters.state) {
      params.push("status=" + encodeURIComponent(filters.state));
    }
    var preset = REMAINING_PRESETS[filters.remaining] || REMAINING_PRESETS[""];
    if (preset.min !== null && preset.min !== undefined) {
      params.push("remaining_min=" + preset.min);
    }
    if (preset.max !== null && preset.max !== undefined) {
      params.push("remaining_max=" + preset.max);
    }
    params.push("sort=" + encodeURIComponent(filters.sort || "remaining"));
    params.push("page=" + state.page);
    params.push("page_size=" + state.pageSize);
    return params.join("&");
  }

  /* 把筛选条件写回界面控件：地址栏里带来的条件要落在控件上，
     否则同事打开链接看着像什么都没筛。 */
  function applyControls() {
    setControlValue("filter-search", state.filters.q);
    setControlValue("filter-state", state.filters.state);
    setControlValue("filter-remaining", state.filters.remaining);
    setControlValue("filter-sort", state.filters.sort);
    var dept = $("filter-dept");
    if (dept && state.filters.dept) {
      dept.value = state.filters.dept;
    }
  }

  function setControlValue(id, value) {
    var node = $(id);
    if (node) {
      node.value = value === undefined || value === null ? "" : String(value);
    }
  }

  function populateDeptFilter() {
    var select = $("filter-dept");
    if (!select) {
      return;
    }
    var seen = {};
    var names = [];
    state.chains.forEach(function (chain) {
      var dept = String(chain.requesting_dept || "");
      if (dept && !seen[dept]) {
        seen[dept] = true;
        names.push(dept);
      }
    });
    /* 地址栏带来的科室可能这一页没有在途袋次，也得让它留在选项里——
       控件显示「全部科室」而实际筛着某个科室，现场会以为筛选没生效。 */
    if (state.filters.dept && !seen[state.filters.dept]) {
      seen[state.filters.dept] = true;
      names.push(state.filters.dept);
    }
    names.sort();
    select.innerHTML = "";
    select.appendChild(new Option("全部科室", ""));
    names.forEach(function (name) {
      select.appendChild(new Option(name, name));
    });
    select.value = state.filters.dept || "";
  }

  /* 剩余时限区间的档位（客户端与服务端同一口径）。 */
  function remainingPreset() {
    return REMAINING_PRESETS[state.filters.remaining] || REMAINING_PRESETS[""];
  }

  function isNumber(value) {
    return typeof value === "number" && isFinite(value);
  }

  /* 一条袋次是否符合当前筛选条件。与服务端 console_query.filter_items
     同一套判定：状态值、科室精确匹配、袋号/申请单号模糊匹配、
     剩余时限区间。**没有时限的袋次不落在任何时限区间里**——它不是
     「还剩 0 分钟」，是没定下这一刻的时限。 */
  function matchesFilter(chain) {
    var q = state.filters.q.trim().toLowerCase();
    if (q) {
      var bag = String(chain.bag_no || "").toLowerCase();
      var request = String(chain.request_no || "").toLowerCase();
      if (bag.indexOf(q) < 0 && request.indexOf(q) < 0) {
        return false;
      }
    }
    if (state.filters.dept && String(chain.requesting_dept || "") !== state.filters.dept) {
      return false;
    }
    if (state.filters.state && statusOf(chain).key !== state.filters.state) {
      return false;
    }
    var preset = remainingPreset();
    if (preset.min !== null || preset.max !== null) {
      if (!chain.due_at) {
        return false;
      }
      var remaining = chain.remaining_seconds;
      if (!isNumber(remaining)) {
        return false;
      }
      if (preset.min !== null && remaining < preset.min * 60) {
        return false;
      }
      if (preset.max !== null && remaining > preset.max * 60) {
        return false;
      }
    }
    return true;
  }

  /* 排序口径：与服务端 console_query.sort_items 一致。
     缺的次级键排在**后面**（没有申请时间的袋次不占先）。 */
  function compareChains(a, b) {
    var order = state.filters.sort || "remaining";
    if (order === "requested_at") {
      var left = String(a.requested_at || "");
      var right = String(b.requested_at || "");
      if (left !== right) {
        if (!left) {
          return 1;
        }
        if (!right) {
          return -1;
        }
        return left < right ? -1 : 1;
      }
      return String(a.bag_no).localeCompare(String(b.bag_no));
    }
    var leftRemaining = isNumber(a.remaining_seconds) ? a.remaining_seconds : Number.MAX_SAFE_INTEGER;
    var rightRemaining = isNumber(b.remaining_seconds) ? b.remaining_seconds : Number.MAX_SAFE_INTEGER;
    if (leftRemaining !== rightRemaining) {
      return leftRemaining - rightRemaining;
    }
    var leftUpdated = String(a.updated_at || "");
    var rightUpdated = String(b.updated_at || "");
    if (leftUpdated !== rightUpdated) {
      if (!leftUpdated) {
        return 1;
      }
      if (!rightUpdated) {
        return -1;
      }
      return leftUpdated < rightUpdated ? -1 : 1;
    }
    return String(a.bag_no).localeCompare(String(b.bag_no));
  }

  function applyFilters() {
    state.filtered = state.chains.filter(matchesFilter);
    state.filtered.sort(compareChains);
  }

  /* 筛选条件变了：回到第一页，重新向服务端要这一页。 */
  function applyFilterChange() {
    state.page = 1;
    applyFilters();
    loadChains({ silent: true });
    syncUrl();
  }

  /* 改筛选条件的统一入口：筛选输入防抖 300 毫秒，别把服务端打爆。 */
  function scheduleFilterChange() {
    if (state.filterTimer) {
      window.clearTimeout(state.filterTimer);
    }
    state.filterTimer = window.setTimeout(function () {
      state.filterTimer = null;
      applyFilterChange();
    }, FILTER_DEBOUNCE_MS);
  }

  /* --- 总览表 ----------------------------------------------------------- */

  function render() {
    var tbody = $("chain-rows");
    if (!tbody) {
      return;
    }
    /* 重画表格要保住滚动位置与选中行：审核岗正看着第 20 行时，
       一次筛选不该把他拽回表头。 */
    var scrollTop = tbody.parentNode ? tbody.parentNode.scrollTop : 0;
    var winY = window.pageYOffset || 0;
    tbody.innerHTML = "";
    /* 服务端已经把这一页筛好排好序了，客户端只做同口径的兜底 */
    var slice = state.filtered.slice(0, state.pageSize);
    if (slice.length === 0) {
      var emptyRow = el("tr");
      var cell = el("td", "cell-empty", "没有符合当前筛选条件的袋次。");
      cell.setAttribute("colspan", "7");
      emptyRow.appendChild(cell);
      tbody.appendChild(emptyRow);
    } else {
      slice.forEach(function (chain) {
        tbody.appendChild(buildRow(chain));
      });
    }
    renderPager();
    var count = $("overview-count");
    if (count) {
      count.textContent = String(state.total);
    }
    if (tbody.parentNode) {
      tbody.parentNode.scrollTop = scrollTop;
    }
    if (window.scrollTo) {
      window.scrollTo(0, winY);
    }
  }

  function buildRow(chain) {
    var status = statusOf(chain);
    var sentinel = sentinelState(chain);
    var tr = el("tr");
    tr.setAttribute("data-bag", chain.bag_no);
    tr.setAttribute("tabindex", "0");
    if (chain.bag_no === state.selected) {
      tr.setAttribute("aria-selected", "true");
    }
    if (sentinel) {
      /* 通道不可达优先于超时：先处理「联系不上」，再谈「来不来得及」。 */
      tr.className = "row--sentinel";
    } else if (status.key === "已超时") {
      tr.className = "row--overdue";
    } else if (status.key === "已闭环") {
      tr.className = "row--closed";
    }

    var bagCell = el("td", "col-bag");
    bagCell.appendChild(el("span", "num", chain.bag_no));
    tr.appendChild(bagCell);

    var requestCell = el("td", "col-request");
    requestCell.appendChild(el("span", "num", chain.request_no || "—"));
    tr.appendChild(requestCell);

    var stageCell = el("td", "col-stage", chain.stage || "—");
    tr.appendChild(stageCell);

    tr.appendChild(el("td", "col-owner", ownerLabel(chain)));

    var remainingCell = el("td", "cell-num");
    var remainingSpan = el("span", "num", formatRemaining(chain.remaining_seconds));
    if (status.key === "已超时") {
      remainingSpan.className = "num num--danger";
    }
    remainingCell.appendChild(remainingSpan);
    tr.appendChild(remainingCell);

    var stateCell = el("td", "col-state");
    var badge = el("span", "badge " + status.badge);
    badge.appendChild(icon(status.icon));
    badge.appendChild(document.createTextNode(status.label));
    stateCell.appendChild(badge);
    var hint = el("span", "row-hint");
    hint.hidden = true;
    stateCell.appendChild(hint);
    /* 兜底过程常驻显示：这一环找过谁、等了多久、升没升级。找的过程不该
       只活在事件链里——审核岗看的是屏。 */
    var note = fallbackNote(chain);
    if (note) {
      var noteSpan = el("span", "row-note" + (chain.fallback.escalation_required ? " row-note--warning" : ""));
      noteSpan.appendChild(icon("icon-route"));
      noteSpan.appendChild(document.createTextNode(note));
      stateCell.appendChild(noteSpan);
    }
    /* 待裁定也常驻显示：这一环等谁裁，写在屏上，别让人去翻事件链。 */
    var arbitrationNoteText = arbitrationNote(chain);
    if (arbitrationNoteText) {
      var arbitrationSpan = el("span", "row-note row-note--warning");
      arbitrationSpan.appendChild(icon("icon-scale"));
      arbitrationSpan.appendChild(document.createTextNode(arbitrationNoteText));
      stateCell.appendChild(arbitrationSpan);
    }
    /* 失联哨兵也常驻显示：通道联系不上，这一行当场标红——屏上不能还写着
       「正常」。最后成功时间与失败次数也一并摆在行上，审核岗不用点开详情
       就知道这条链卡了多久。 */
    if (sentinel) {
      var sentinelBadge = el("span", "badge badge--danger badge--block");
      sentinelBadge.appendChild(icon("icon-wifi-off"));
      sentinelBadge.appendChild(document.createTextNode("通道不可达"));
      stateCell.appendChild(sentinelBadge);
      var sentinelSpan = el("span", "row-note row-note--danger");
      sentinelSpan.appendChild(icon("icon-alert-triangle"));
      sentinelSpan.appendChild(document.createTextNode(sentinelNote(chain)));
      stateCell.appendChild(sentinelSpan);
    }
    tr.appendChild(stateCell);

    var actionCell = el("td", "col-action");
    var action = el("button", "btn btn--sm btn--ghost", "查看");
    action.type = "button";
    action.setAttribute("data-action", "detail");
    action.setAttribute("aria-label", "查看 " + chain.bag_no + " 的环节时间线");
    actionCell.appendChild(action);
    tr.appendChild(actionCell);

    tr.addEventListener("click", function (event) {
      if (event.target && event.target.getAttribute("data-action") === "detail") {
        event.stopPropagation();
      }
      openDetail(chain.bag_no);
    });
    tr.addEventListener("keydown", function (event) {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        openDetail(chain.bag_no);
      }
    });
    return tr;
  }

  function renderPager() {
    var info = $("pager-info");
    var total = state.total;
    var pages = Math.max(1, state.pages);
    if (info) {
      info.textContent =
        "第 " +
        state.page +
        " / " +
        pages +
        " 页 · 筛选后共 " +
        total +
        " 条 · 每页 " +
        state.pageSize +
        " 条";
    }
    var prev = $("pager-prev");
    var next = $("pager-next");
    if (prev) {
      prev.disabled = state.page <= 1;
    }
    if (next) {
      next.disabled = state.page >= pages;
    }
    var meta = $("overview-meta");
    if (meta) {
      meta.textContent =
        (SORT_LABELS[state.filters.sort] || SORT_LABELS.remaining) +
        " · 每页 " +
        state.pageSize +
        " 条" +
        (hasActiveFilter() ? " · 已筛选" : "");
    }
  }

  /* 就地更新一行：只改这一行的状态列、剩余时限与顺序提示，不整页刷新 */
  /* 就地更新一行：只改这一行的状态列、剩余时限与排序位，不整页刷新。
   *
   * 三件事同时做：
   *   1. **状态列与剩余时限**跟着事件走（事件只给 due_at，时限自己算）；
   *   2. **排序位**重排——这一行的剩余时限变了，它该挪到该在的位置上；
   *   3. **筛选联动**——状态变了可能不再符合当前筛选条件（筛「已超时」，
   *      这一行刚被救回来就该走），留在屏上会让人以为筛选没生效。
   */
  function updateRow(bagNo, patch, hintText) {
    var index = -1;
    for (var i = 0; i < state.chains.length; i += 1) {
      if (state.chains[i].bag_no === bagNo) {
        index = i;
        break;
      }
    }
    if (index < 0) {
      return false;
    }
    var chain = state.chains[index];
    Object.keys(patch || {}).forEach(function (key) {
      chain[key] = patch[key];
    });
    /* 事件只带 due_at，剩余时限得自己算——不然这一行的倒计时还停在旧值。 */
    if (patch && patch.due_at) {
      chain.remaining_seconds = Math.floor(
        (new Date(patch.due_at).getTime() - Date.now()) / 1000
      );
    }
    applyFilters();
    var tbody = $("chain-rows");
    if (!tbody) {
      return false;
    }
    var old = tbody.querySelector('tr[data-bag="' + bagNo + '"]');
    /* 这一行还该不该留在屏上：筛选条件没变就该留，变了就走。 */
    var visible = false;
    state.filtered.forEach(function (item) {
      if (item.bag_no === bagNo) {
        visible = true;
      }
    });
    if (!visible) {
      if (old && old.parentNode) {
        old.parentNode.removeChild(old);
      }
      renderPager();
      return true;
    }
    var fresh = buildRow(chain);
    if (old && old.parentNode) {
      /* 焦点原本在这一行上时，换行之后要还回新行——审核岗正用键盘选着
         袋次时，一行事件不该把焦点扔到 body 去。 */
      var hadFocus = old === document.activeElement;
      old.parentNode.replaceChild(fresh, old);
      if (hadFocus) {
        fresh.focus();
      }
    } else {
      tbody.appendChild(fresh);
    }
    /* 只挪行，不重建行：其余行的 DOM 节点原样留着，滚动位置与选中行都不动。 */
    repositionRows();
    if (hintText) {
      flashRow(fresh, hintText);
    }
    renderPager();
    return true;
  }

  /* 按当前排序口径把这一页的行重新摆位。
   *
   * 摆位只动**顺序**，不动节点：别行的 DOM 节点还是原来那个，滚动位置与
   * 选中行都不会丢。摆完把滚动位置还回去——行挪动本身不该让页面跳一下。
   */
  function repositionRows() {
    var tbody = $("chain-rows");
    if (!tbody) {
      return;
    }
    var rows = Array.prototype.slice.call(tbody.querySelectorAll("tr[data-bag]"));
    rows.sort(function (a, b) {
      return compareChains(
        chainByBag(a.getAttribute("data-bag")),
        chainByBag(b.getAttribute("data-bag"))
      );
    });
    var scrollTop = tbody.parentNode ? tbody.parentNode.scrollTop : 0;
    var winY = window.pageYOffset || 0;
    rows.forEach(function (row, index) {
      var current = tbody.children[index];
      if (current !== row) {
        tbody.insertBefore(row, current || null);
      }
    });
    if (tbody.parentNode) {
      tbody.parentNode.scrollTop = scrollTop;
    }
    if (window.scrollTo) {
      window.scrollTo(0, winY);
    }
  }

  function chainByBag(bagNo) {
    for (var i = 0; i < state.chains.length; i += 1) {
      if (state.chains[i].bag_no === bagNo) {
        return state.chains[i];
      }
    }
    return { bag_no: bagNo, remaining_seconds: Number.MAX_SAFE_INTEGER, updated_at: "" };
  }

  function flashRow(tr, hintText) {
    if (!tr) {
      return;
    }
    tr.classList.add("row--flash");
    var hint = tr.querySelector(".row-hint");
    if (hint) {
      hint.textContent = hintText;
      hint.hidden = false;
    }
    window.setTimeout(function () {
      tr.classList.remove("row--flash");
      if (hint) {
        hint.hidden = true;
        hint.textContent = "";
      }
    }, HINT_TTL_MS);
  }

  /* --- 即时反馈：行内提示 + 顶部提示条 ----------------------------------
   * 认领冲突、跳环被拒、回写挂起这三件事有个共同点：**回传的人以为自己做
   * 完了**。不立刻说清楚，下一班的人打开台子只看到链还在原地，会以为系统
   * 卡住了。因此这三类一律同时给行内提示（贴在这一行上）与顶部提示条
   * （离开这一行也看得见），3 秒后自动消失。
   *
   * **焦点不丢**：提示条不可聚焦、不抢焦点；行内提示挂在状态格里，不改
   * DOM 顺序。就地更新那一行时若焦点原本在行上，更新后要还回新行。
   */
  function feedback(tone, message, bagNo, title) {
    var spec = FEEDBACK_TONES[tone] || FEEDBACK_TONES.info;
    /* 提示语的头：优先用事件自己的说法（「认领冲突」「回写未成功」），
       没有就给语气标签（「提示」「失败」）。语气标签是兜底，不是标题。 */
    var label = title || spec.label;
    var text = label + "：" + message;
    if (bagNo) {
      showRowHint(bagNo, tone, text);
    }
    showToast(tone, text);
  }

  function showRowHint(bagNo, tone, text) {
    var row = document.querySelector('#chain-rows tr[data-bag="' + bagNo + '"]');
    if (!row) {
      return;
    }
    var hint = row.querySelector(".row-hint");
    if (!hint) {
      return;
    }
    hint.className = "row-hint row-hint--" + tone;
    hint.textContent = text;
    hint.hidden = false;
    window.setTimeout(function () {
      hint.hidden = true;
      hint.textContent = "";
      hint.className = "row-hint";
    }, FEEDBACK_TTL_MS);
  }

  function showToast(tone, text) {
    var host = $("toast-host");
    if (!host) {
      return;
    }
    var spec = FEEDBACK_TONES[tone] || FEEDBACK_TONES.info;
    var node = el("div", "toast toast--" + tone);
    node.appendChild(icon(spec.icon));
    node.appendChild(el("span", "toast__text", text));
    host.appendChild(node);
    /* 最多留三条：提示是流水，不留档 */
    while (host.children.length > 3) {
      host.removeChild(host.firstChild);
    }
    window.setTimeout(function () {
      if (node.parentNode) {
        node.parentNode.removeChild(node);
      }
    }, FEEDBACK_TTL_MS);
  }

  /* 链上事件 → 即时反馈。同一件事只提示一次（按事件序号去重）。 */
  function scanChainFeedback(events, bagNo) {
    if (!events || !events.length) {
      return;
    }
    events.forEach(function (event) {
      var spec = FEEDBACK_EVENTS[event.kind];
      if (!spec) {
        return;
      }
      var key = bagNo + "#" + event.seq;
      if (state.seenFeedback[key]) {
        return;
      }
      state.seenFeedback[key] = true;
      var message = spec.message;
      if (event.detail && event.detail.stage) {
        message = message + "（" + event.detail.stage + "）";
      }
      feedback(spec.tone, message, bagNo, spec.title);
    });
  }

  /* --- 错态的处置办法：把「该找谁、该做什么」变成一次点击 ---------------
   * 「联系信息科」不是一句客套话：它把现场能查到的账（哪条通道、什么错误码、
   * 最后成功时间、连续失败几次）拼成一段能直接粘进工作群的话。
   */
  function handleErrorAction(action) {
    if (action === "retry") {
      loadChains();
      loadChannels();
      showToast("info", "正在重试取数");
      return;
    }
    if (action === "file-delivery") {
      var inbox =
        (state.channels && state.channels.inbox_dir) || "data/inbox/";
      copyText(
        "床旁投递目录：" + inbox + "（把这一班的输血记录导出成 xlsx 或 csv 放进去，受理台会自动受理）"
      );
      showToast("info", "投递目录已复制：" + inbox);
      return;
    }
    if (action === "fill-columns") {
      var missing = missingColumns();
      copyText(
        "投递表缺列：" +
          missing +
          "。补齐后重新投递即可，不用重录整张表。（期望列：" +
          (expectedColumns() || "袋号") +
          "）"
      );
      showToast("info", "缺哪几列已复制：" + missing);
      return;
    }
    if (action === "contact-it") {
      copyText(diagnosticSummary());
      showToast("info", "排障摘要已复制，可直接粘进工作群");
      return;
    }
  }

  /* 缺哪几列：后端把缺列写在错误值的回显里，前端不另编一套列名 */
  function missingColumns() {
    var detail = state.errorDetail || {};
    if (detail.value) {
      return String(detail.value);
    }
    var message = detail.message || "";
    var matched = message.match(/缺[^：:]*列[：:]\s*([^。；;]+)/);
    return matched ? matched[1].trim() : "（见错误详情）";
  }

  function expectedColumns() {
    var detail = state.errorDetail || {};
    return detail.expected ? String(detail.expected) : "";
  }

  function diagnosticSummary() {
    var detail = state.errorDetail || {};
    var lines = [
      "【临床用血审核闭环系统 · 受理台排障】",
      "错态：" + ((ERROR_KINDS[state.errorKind] || ERROR_KINDS.service).title),
      "错误码：" + (detail.code || "—"),
      "详情：" + (detail.message || "—"),
      "最后成功时间：" + (detail.last_success_at || "—"),
      "已连续失败：" + (detail.failure_count || 0) + " 次",
    ];
    if (state.channels) {
      lines.push("当前在用通道：" + (state.channels.active || "—"));
    }
    return lines.join("\n");
  }

  /* 复制到剪贴板：浏览器不给权限时退回「选中文本」，不能静默失败 */
  function copyText(text) {
    if (window.navigator && window.navigator.clipboard) {
      window.navigator.clipboard.writeText(text).catch(function () {
        showToast("warning", "复制失败，请手动选中下面的文字");
      });
      return;
    }
    showToast("warning", "当前浏览器不支持自动复制，请手动记录");
  }

  /* --- 详情抽屉：九环节时间线 ------------------------------------------- */

  function openDetail(bagNo) {
    state.selected = bagNo;
    var rows = document.querySelectorAll("#chain-rows tr");
    for (var i = 0; i < rows.length; i += 1) {
      if (rows[i].getAttribute("data-bag") === bagNo) {
        rows[i].setAttribute("aria-selected", "true");
      } else {
        rows[i].removeAttribute("aria-selected");
      }
    }
    return getJSON(API.chain + encodeURIComponent(bagNo))
      .then(function (payload) {
        renderDetail(payload);
      })
      .catch(function (error) {
        showError(error);
      });
  }

  function renderDetail(payload) {
    var summary = payload.summary || {};
    var nodes = payload.stages || [];
    var meta = $("timeline-meta");
    if (meta) {
      meta.textContent = (summary.bag_no || "") + " · " + (summary.requesting_dept || "—");
    }

    var list = $("timeline");
    if (!list) {
      return;
    }
    list.innerHTML = "";
    var bySeq = {};
    nodes.forEach(function (node) {
      bySeq[node.seq] = node;
    });
    var currentSeq = 0;
    nodes.forEach(function (node) {
      if (!node.ended_at && node.seq > currentSeq) {
        currentSeq = node.seq;
      }
    });

    var config = state.stages.length ? state.stages : nodes.map(function (node) {
      return { seq: node.seq, stage: node.stage, role: "", deadline_minutes: 0, required: true };
    });

    config.forEach(function (spec) {
      var node = bySeq[spec.seq];
      list.appendChild(buildTimelineItem(spec, node, currentSeq));
    });

    /* 失联哨兵：通道联系不上时，时间线顶上先挂一条提示 */
    renderSentinelNotice(summary);

    /* 不良反应是旁路：不在九环节序列里，但一旦触发就要显式挂出来 */
    list.appendChild(buildAdverseItem(nodes, summary));

    renderAnchors(payload);

    /* 链上记着的认领冲突 / 环节被卡 / 回写挂起，当场提示一次 */
    scanChainFeedback(payload.events, summary.bag_no || state.selected);
  }

  function buildTimelineItem(spec, node, currentSeq) {
    var item = el("li", "timeline__item");
    var marker = el("span", "timeline__marker");
    marker.setAttribute("aria-hidden", "true");
    var body = el("span", "timeline__body");
    var stageName = el("span", "timeline__stage", spec.stage || (node ? node.stage : "—"));
    body.appendChild(stageName);

    if (node) {
      var done = Boolean(node.ended_at);
      var overdue = !done && node.due_at && new Date(node.due_at).getTime() < Date.now();
      item.classList.add(done ? "is-done" : node.seq === currentSeq ? "is-active" : "is-pending");
      if (overdue) {
        item.classList.add("is-overdue");
      }
      marker.appendChild(icon(done ? "icon-circle-check" : overdue ? "icon-alert-triangle" : "icon-circle-dot"));

      var who = "";
      if (node.responsible) {
        who = (node.responsible.dept || "") + (node.responsible.staff_id ? " · " + node.responsible.staff_id : "");
      }
      var timeText = done ? node.ended_at : node.started_at || node.due_at;
      body.appendChild(
        el("span", "timeline__meta", (timeText ? clockOf(timeText) : "待回传") + (who ? " · " + who : ""))
      );
      var note = node.note || "";
      if (!done && node.due_at) {
        var rest = Math.floor((new Date(node.due_at).getTime() - Date.now()) / 1000);
        note = overdue ? overdueText(rest) : "剩余 " + formatRemaining(rest);
      }
      body.appendChild(el("span", "timeline__note", note || "已留痕"));
    } else {
      item.classList.add("is-pending");
      marker.appendChild(icon("icon-clock"));
      var role = spec.role ? " · " + spec.role : "";
      var dept = spec.dept ? " · " + spec.dept : "";
      body.appendChild(el("span", "timeline__meta", "待回传" + role + dept));
      var limit = spec.deadline_minutes ? "时限 " + spec.deadline_minutes + " 分钟" : "本院口径待定";
      body.appendChild(el("span", "timeline__note", limit));
    }
    item.appendChild(marker);
    item.appendChild(body);
    return item;
  }

  function buildAdverseItem(nodes, summary) {
    var item = el("li", "timeline__item is-branch");
    var marker = el("span", "timeline__marker");
    marker.setAttribute("aria-hidden", "true");
    var body = el("span", "timeline__body");
    var triggered = String(summary.state || "") === "不良反应处置中";
    var branchNode = null;
    nodes.forEach(function (node) {
      if (String(node.stage || "").indexOf("不良反应") >= 0) {
        branchNode = node;
      }
    });
    if (branchNode) {
      triggered = true;
    }
    body.appendChild(el("span", "timeline__stage", "不良反应处置（旁路）"));
    if (triggered) {
      item.classList.add("is-overdue");
      marker.appendChild(icon("icon-shield-alert"));
      body.appendChild(
        el("span", "timeline__meta", branchNode && branchNode.started_at ? clockOf(branchNode.started_at) : "已上报")
      );
      body.appendChild(el("span", "timeline__note", "处置记录未填，处置分支不关闭"));
    } else {
      marker.appendChild(icon("icon-shield-alert"));
      body.appendChild(el("span", "timeline__meta", "未触发"));
      body.appendChild(el("span", "timeline__note", "上报后强制开处置分支"));
    }
    item.appendChild(marker);
    item.appendChild(body);
    return item;
  }

  /* --- 原文依据 --------------------------------------------------------- */

  function renderAnchors(payload) {
    var list = $("anchors");
    var meta = $("anchor-meta");
    if (!list) {
      return;
    }
    list.innerHTML = "";
    var rows = [];

    (payload.stages || []).forEach(function (node) {
      if (node.source_anchor) {
        rows.push({
          label: node.stage,
          anchor: node.source_anchor,
          kind: "stage",
          seq: node.seq,
        });
      }
    });

    (payload.issues || []).forEach(function (issue) {
      var anchor = "";
      if (issue.source_row) {
        anchor = "投递表第 " + issue.source_row + " 行";
      }
      if (issue.field_path) {
        anchor = anchor ? anchor + " · " + issue.field_path : issue.field_path;
      }
      rows.push({
        label: issue.code + "（" + (issue.field_path || "—") + "）",
        anchor: anchor || issue.message,
        kind: "issue",
        message: issue.message,
        value: issue.value,
        expected: issue.expected,
        severity: issue.severity,
      });
    });

    (payload.events || []).forEach(function (event) {
      if (event.anchor && event.anchor.display) {
        rows.push({
          label: event.kind,
          anchor: event.anchor.display,
          kind: "event",
          seq: event.seq,
          at: event.at,
          subject: event.subject,
        });
      }
    });

    if (meta) {
      meta.textContent = rows.length + " 条可点回";
    }
    if (rows.length === 0) {
      var empty = el("li", "anchors__empty", "这条袋次暂无可点回的原文坐标。");
      list.appendChild(empty);
      return;
    }
    rows.forEach(function (row) {
      list.appendChild(buildAnchorRow(row));
    });
  }

  function buildAnchorRow(row) {
    var item = el("li", "anchors__item");
    var button = el("button", "anchors__toggle");
    button.type = "button";
    button.setAttribute("aria-expanded", "false");
    var head = el("span", "anchors__head");
    head.appendChild(icon("icon-file-text"));
    head.appendChild(el("span", "anchors__label", row.label));
    button.appendChild(head);
    button.appendChild(el("span", "anchors__anchor", row.anchor || "—"));
    item.appendChild(button);

    var detail = el("div", "anchors__detail");
    detail.hidden = true;
    var parts = [];
    if (row.message) {
      parts.push("说明：" + row.message);
    }
    if (row.value !== undefined && row.value !== null && row.value !== "") {
      parts.push("实得：" + row.value);
    }
    if (row.expected) {
      parts.push("期望：" + row.expected);
    }
    if (row.at) {
      parts.push("发生：" + clockOf(row.at));
    }
    if (row.subject) {
      parts.push("主体：" + row.subject);
    }
    parts.push("来源：" + row.anchor || "—");
    if (row.seq) {
      parts.push("序号：" + row.seq);
    }
    detail.appendChild(el("p", "anchors__text", parts.join(" · ")));
    item.appendChild(detail);

    button.addEventListener("click", function () {
      var open = item.classList.toggle("is-open");
      button.setAttribute("aria-expanded", open ? "true" : "false");
      detail.hidden = !open;
    });
    return item;
  }

  /* --- 告警 ------------------------------------------------------------- */

  function collectAlert(event) {
    var detail = event.detail || {};
    var item = null;
    if (event.kind === "missed.ring") {
      item = {
        level: "danger",
        icon: "icon-alert-triangle",
        title: (event.bag_no || "") + " " + (detail.stage || "") + " " + overdueText(detail.overdue_seconds),
        meta: "责任科室：" + (detail.dept || "—") + (detail.staff_id ? " · " + detail.staff_id : ""),
        bagNo: event.bag_no,
      };
    } else if (event.kind === "sentinel.triggered") {
      item = {
        level: "danger",
        icon: "icon-wifi-off",
        title: "通道不可达（" + (event.bag_no || "") + "）",
        meta:
          (detail.channel_id || "责任通道") +
          " · " +
          (detail.reason || "连续失败达阈值，已置哨兵") +
          (detail.failure_count ? " · 已连续失败 " + detail.failure_count + " 次" : ""),
        bagNo: event.bag_no,
      };
    } else if (event.kind === "sentinel.escalation") {
      item = {
        level: "warning",
        icon: "icon-arrow-left-right",
        title: (event.bag_no || "") + " 已升级：" + (detail.reason || "超时未响应"),
        meta: "接收方：" + (detail.dept || detail.target || "—"),
        bagNo: event.bag_no,
      };
    } else if (event.kind === "claim.lease_expired") {
      item = {
        level: "danger",
        icon: "icon-user-round",
        title: (event.bag_no || "") + " 责任人失联：" + (detail.stage || "本环"),
        meta:
          "前一责任方 " +
          (detail.previous_dept || "—") +
          (detail.previous_staff_id ? "·" + detail.previous_staff_id : "") +
          " · 认领租约 " +
          (detail.lease_seconds || 0) +
          " 秒到期未续，认领已回收，这一环回到待认领",
        bagNo: event.bag_no,
      };
    } else if (event.kind === "route.fallback_escalated") {
      item = {
        level: "warning",
        icon: "icon-route",
        title: (event.bag_no || "") + " 兜底无人认领，已升级：" + (detail.stage || "本环"),
        meta: detail.reason || "连续两跳无人认领，已按兜底阶梯找过并升级",
        bagNo: event.bag_no,
      };
    } else if (event.kind === "arbitration.requested") {
      item = {
        level: "warning",
        icon: "icon-scale",
        title:
          (event.bag_no || "") +
          " 待裁定：" +
          (detail.label || detail.field_name || "两套记录对不上") +
          "（" +
          (detail.stage || "本环") +
          "）",
        meta:
          "血库与床旁两套记录跨在发血时间两侧，等" +
          (detail.dept || "责任科室") +
          "裁定；裁定前这一环不推进，系统不替人挑一边",
        bagNo: event.bag_no,
      };
    } else if (event.kind === "admission.rejected") {
      /* 拒收：这条申请没进链，链上看不到它——告警区是它唯一的落点 */
      item = {
        level: "warning",
        icon: "icon-circle-x",
        title:
          (event.bag_no || "") +
          " 被拒收：" +
          (detail.emergency ? "急救额度已满" : "在途袋次已到上限"),
        meta:
          (detail.reason || "") +
          "｜当时在途 " +
          (detail.in_flight || 0) +
          " 条（上限 " +
          (detail.limit || 0) +
          " 条）｜依据：" +
          (detail.basis || "—"),
        bagNo: event.bag_no,
      };
    }
    if (item) {
      item.seq = event.seq;
      state.alerts.unshift(item);
      state.alerts = state.alerts.slice(0, 30);
    }
  }

  function renderAlerts() {
    var list = $("alerts");
    var meta = $("alert-meta");
    if (!list) {
      return;
    }
    list.innerHTML = "";
    if (meta) {
      meta.textContent = state.alerts.length + " 条未处理";
    }
    if (state.alerts.length === 0) {
      list.appendChild(
        el("li", "alerts__empty", "暂无漏环告警。某一环超了时，这里会当场报到责任科室。")
      );
      return;
    }
    state.alerts.forEach(function (alert) {
      var item = el("li", "alerts__item alerts__item--" + alert.level);
      var iconBox = el("span", "alerts__icon");
      iconBox.setAttribute("aria-hidden", "true");
      iconBox.appendChild(icon(alert.icon));
      item.appendChild(iconBox);
      var body = el("span", "alerts__body");
      body.appendChild(el("span", "alerts__title", alert.title || "—"));
      body.appendChild(el("span", "alerts__meta", alert.meta || ""));
      item.appendChild(body);
      if (alert.bagNo) {
        item.addEventListener("click", function () {
          openDetail(alert.bagNo);
        });
      }
      list.appendChild(item);
    });
  }

  /* --- 实时事件流 ------------------------------------------------------- */

  function connectStream() {
    if (state.reconnectTimer) {
      window.clearTimeout(state.reconnectTimer);
      state.reconnectTimer = null;
    }
    if (!window.EventSource) {
      setChannelState("实时通道：本浏览器不支持");
      return;
    }
    var source = new EventSource(API.stream + "?after=" + state.lastSeq);
    source.onopen = function () {
      state.reconnectAttempts = 0;
      setChannelState("实时通道：已连接");
      showReconnectBanner(false);
    };
    source.onerror = function () {
      /* 第几次重连写在屏上：现场看到「第 1 次」和「第 20 次」要做的不是同一件事
         ——前者等等就好，后者该找信息科了。
         状态条那一栏只说「已断开」，重连次数由右侧的横幅承担：同一句话说两遍
         只会让人以为是两件事。 */
      state.reconnectAttempts += 1;
      setChannelState("实时通道：已断开");
      showReconnectBanner(true);
      source.close();
      state.reconnectTimer = window.setTimeout(connectStream, RECONNECT_DELAY_MS);
    };
    EVENT_KINDS.forEach(function (kind) {
      source.addEventListener(kind, onStreamEvent);
    });
    /* 投递层自己的两条提示也订阅：积压与补发截断。它们不是业务事件，
       但**必须让人看见**——实时通道不会静默少给事件。 */
    source.addEventListener("stream.backlog", onStreamBacklog);
    source.addEventListener("stream.resync", onStreamResync);
    state.source = source;
  }

  function showReconnectBanner(visible) {
    var node = $("status-reconnect");
    if (node) {
      node.hidden = !visible;
    }
    var text = $("status-reconnect-text");
    if (text && visible) {
      text.textContent =
        "实时通道已断开，正在重连，第 " + state.reconnectAttempts + " 次";
    }
  }

  /* 手动重连：不等 3 秒退避，立刻再试一次 */
  function reconnectNow() {
    state.reconnectAttempts += 1;
    if (state.reconnectTimer) {
      window.clearTimeout(state.reconnectTimer);
      state.reconnectTimer = null;
    }
    connectStream();
  }

  function onStreamEvent(message) {
    var payload = parseStreamPayload(message);
    if (!payload) {
      return;
    }
    if (typeof payload.seq === "number" && payload.seq > state.lastSeq) {
      state.lastSeq = payload.seq;
    }
    handleEvent(payload);
    updateStatusBar();
  }

  function parseStreamPayload(message) {
    try {
      return JSON.parse(message.data);
    } catch (error) {
      return null;
    }
  }

  /* --- 背压与补发：实时通道不会静默少给事件 ------------------------------
   * 缓冲塞满（客户端读得慢）时，服务端发一条「事件积压」提示；补发到上界
   * 时发一条「补发截断」提示。两条都带「从哪一条续上」，浏览器按那条数把
   * 事件补齐——补发与推送可能重叠，按序号去重即可（state.lastSeq 守卫）。
   */

  function onStreamBacklog(message) {
    var payload = parseStreamPayload(message);
    if (!payload) {
      return;
    }
    showToast(
      "warning",
      "实时通道积压：" +
        payload.dropped +
        " 条事件没及时送到，正在从第 " +
        payload.resume_after +
        " 条补齐"
    );
    resyncFrom(payload.resume_after);
  }

  function onStreamResync(message) {
    var payload = parseStreamPayload(message);
    if (!payload) {
      return;
    }
    showToast(
      "info",
      "补发到达上界，还有 " + payload.remaining + " 条待补齐，正在翻页补齐"
    );
    resyncFrom(payload.next_after);
  }

  function resyncFrom(after) {
    var cursor = typeof after === "number" ? after : state.lastSeq;
    return getJSON(
      API.events + "?after=" + encodeURIComponent(cursor) + "&limit=200"
    )
      .then(function (payload) {
        var events = (payload && payload.events) || [];
        var applied = 0;
        events.forEach(function (event) {
          /* 补发与推送可能重叠：序号不大于已应用的就跳过，不重复上屏 */
          if (typeof event.seq === "number" && event.seq <= state.lastSeq) {
            return;
          }
          if (typeof event.seq === "number") {
            state.lastSeq = event.seq;
          }
          collectAlert(event);
          applied += 1;
        });
        if (applied) {
          renderAlerts();
          updateStatusBar();
        }
        /* 补齐之后总览表按当前状态重画一次：漏掉的那几环不该只躺在告警区 */
        loadChains({ silent: true });
        return applied;
      })
      .catch(function (error) {
        showError(error);
      });
  }

  function handleEvent(event) {
    var detail = event.detail || {};
    var bagNo = event.bag_no || "";

    if (event.kind === "request.accepted") {
      getJSON(API.chain + encodeURIComponent(bagNo))
        .then(function (payload) {
          var summary = payload.summary || {};
          var known = false;
          state.chains.forEach(function (chain) {
            if (chain.bag_no === summary.bag_no) {
              known = true;
            }
          });
          if (!known && summary.bag_no) {
            state.chains.unshift(summary);
            applyFilters();
            render();
          }
        })
        .catch(function () {
          /* 新袋次详情拿不到就等下一轮刷新，不空转 */
        });
      return;
    }

    if (event.kind === "stage.advanced") {
      var patch = {
        stage: detail.stage || "",
        state: detail.state || "",
        responsible: detail.responsible || "",
      };
      if (detail.due_at) {
        patch.due_at = detail.due_at;
        patch.remaining_seconds = Math.floor((new Date(detail.due_at).getTime() - Date.now()) / 1000);
      }
      /* 行内提示写清「谁接了哪一环」：光写「推进到 X」，
         审核岗还得自己去查这一环现在归谁。 */
      var who = detail.responsible || "";
      var hint = who
        ? who + " 接了 " + (detail.stage || "这一环")
        : "推进到 " + (detail.stage || "");
      updateRow(bagNo, patch, hint);
      if (bagNo === state.selected) {
        openDetail(bagNo);
      }
      return;
    }

    if (event.kind === "admission.rejected") {
      /* 拒收：这条申请**没进链**，总览表里没有它——告警区是它唯一的落点。
         告警要带依据与当时的在途数，审核岗当场就能答「为什么没进来」。 */
      collectAlert(event);
      renderAlerts();
      return;
    }

    if (event.kind === "writeback.result") {
      /* 回写没成功不是「安静地失败」：链挂在待回写，审核岗看到的是「还欠一次
         写回」，因此当场给一次即时提示。 */
      var written = detail.ok === true;
      updateRow(bagNo, {}, written ? "已回写 EMR" : "回写未成功");
      feedback(
        written ? "success" : "danger",
        written
          ? "记录号 " + (detail.target_resource_id || "—")
          : "已挂起待回写" + (detail.error ? "（" + detail.error + "）" : ""),
        bagNo,
        written ? "已回写 EMR" : "回写未成功"
      );
      return;
    }

    if (event.kind === "missed.ring") {
      collectAlert(event);
      renderAlerts();
      updateRow(bagNo, {}, "已超时");
      return;
    }

    if (event.kind === "sentinel.triggered") {
      /* 通道不可达：这一行当场标红，不等下一次整页刷新。 */
      collectAlert(event);
      renderAlerts();
      updateRow(
        bagNo,
        {
          sentinel: {
            status: "触发",
            channel_id: detail.channel_id || "",
            seq: detail.seq || 0,
            stage: detail.stage || "",
            reason: detail.reason || "",
            failure_count: detail.failure_count || 0,
            last_success_at: detail.last_success_at || "",
          },
        },
        "通道不可达"
      );
      feedback(
        "danger",
        (detail.channel_id || "责任通道") + " 不可达，已标红",
        bagNo,
        "通道不可达"
      );
      return;
    }

    if (event.kind === "sentinel.switched") {
      /* 切备用：棒交出去了，屏上要说清交给谁。 */
      feedback(
        "warning",
        "已切到备用通道 " +
          (detail.to_dept || "") +
          "·" +
          (detail.to_staff || detail.to_channel || "—"),
        bagNo,
        "已切备用通道"
      );
      updateRow(bagNo, {}, "已切备用通道");
      return;
    }

    if (event.kind === "sentinel.recovered") {
      /* 恢复自愈：红标撤掉，袋次重新纳入派发队列。 */
      updateRow(bagNo, { sentinel: null }, "通道已恢复");
      feedback(
        "success",
        (detail.channel_id || "通道") + " 已恢复，重新纳入派发队列",
        bagNo,
        "通道已恢复"
      );
      if (bagNo === state.selected) {
        openDetail(bagNo);
      }
      return;
    }

    if (event.kind === "sentinel.escalation") {
      collectAlert(event);
      renderAlerts();
      updateRow(bagNo, {}, "已升级");
      return;
    }

    if (event.kind === "claim.lease_expired") {
      collectAlert(event);
      renderAlerts();
      updateRow(bagNo, {}, "责任人失联");
      return;
    }

    if (event.kind === "route.fallback_attempt") {
      /* 每一跳都推上来会很吵：找的过程留在事件链里可复核，屏上只出结果。 */
      return;
    }

    if (event.kind === "route.fallback_dispatched") {
      feedback(
        "success",
        "兜底第 " + (detail.hop || 0) + " 跳派给 " + (detail.dept || "—") + "·" + (detail.staff_id || "—"),
        bagNo,
        "兜底已派发"
      );
      updateRow(bagNo, {}, "兜底已派发");
      return;
    }

    if (event.kind === "route.fallback_escalated") {
      collectAlert(event);
      renderAlerts();
      feedback(
        "warning",
        (detail.reason || "连续两跳无人认领") + "，已升级",
        bagNo,
        "兜底已升级"
      );
      updateRow(bagNo, {}, "兜底已升级");
      return;
    }

    if (event.kind === "arbitration.requested") {
      /* 跨段口径对不上：这一环停在原地等人裁定，屏上标黄。 */
      collectAlert(event);
      renderAlerts();
      feedback(
        "warning",
        (detail.label || detail.field_name || "两套记录对不上") +
          "：血库与床旁两套记录跨在发血时间两侧，等" +
          (detail.dept || "责任科室") + "裁定",
        bagNo,
        "待裁定"
      );
      updateRow(
        bagNo,
        {
          arbitration: {
            pending: true,
            count: 1,
            items: [
              {
                request_id: detail.request_id || "",
                stage: detail.stage || "",
                field_name: detail.field_name || "",
                label: detail.label || detail.field_name || "",
                reason: detail.reason || "",
                responsible_dept: detail.dept || "",
                responsible_staff: detail.staff_id || "",
                blood_bank: detail.blood_bank || {},
                bedside: detail.bedside || {},
              },
            ],
          },
        },
        "已挂起"
      );
      return;
    }

    if (event.kind === "arbitration.resolved") {
      feedback(
        "success",
        (detail.label || detail.field_name || "口径冲突") +
          "已按" +
          (detail.chosen_side === "blood_bank" ? "血库" : "床旁") +
          "侧裁定（裁定人 " +
          (detail.adjudicator || "—") +
          "）",
        bagNo,
        "裁定完成"
      );
      updateRow(
        bagNo,
        { arbitration: { pending: false, count: 0, items: [] } },
        "已裁定"
      );
      return;
    }

    if (event.kind === "arbitration.applied") {
      /* 边界清楚的那一份按口径取边写回了链上——不静默合并，写回也留痕。 */
      return;
    }
  }

  /* --- 状态条 ----------------------------------------------------------- */

  function setChannelState(text) {
    var node = $("status-channel-text");
    if (node) {
      node.textContent = text;
    }
  }

  function updateStatusBar() {
    var seq = $("status-seq");
    if (seq) {
      seq.textContent = String(state.lastSeq);
    }
    var last = $("status-last");
    if (last) {
      last.textContent = state.lastSuccess ? nowText() : "—";
    }
    var mode = $("status-mode");
    if (mode) {
      var kinds = {};
      state.chains.forEach(function (chain) {
        if (chain.source_kind) {
          kinds[chain.source_kind] = true;
        }
      });
      var names = Object.keys(kinds).map(function (kind) {
        return SOURCE_LABELS[kind] || kind;
      });
      mode.textContent = "取数形态：" + (names.length ? names.join(" + ") : "—");
    }
  }

  /* --- 交互接线 --------------------------------------------------------- */

  function wire() {
    /* 筛选条件一律走服务端：口径只有一份，界面自己筛一遍会出现两套结论。
       状态、科室、时限改完立刻生效；关键字输入防抖 300 毫秒。 */
    var search = $("filter-search");
    if (search) {
      search.addEventListener("input", function () {
        state.filters.q = search.value || "";
        scheduleFilterChange();
      });
    }
    var dept = $("filter-dept");
    if (dept) {
      dept.addEventListener("change", function () {
        state.filters.dept = dept.value || "";
        applyFilterChange();
      });
    }
    var statusFilter = $("filter-state");
    if (statusFilter) {
      statusFilter.addEventListener("change", function () {
        state.filters.state = statusFilter.value || "";
        applyFilterChange();
      });
    }
    var remainingFilter = $("filter-remaining");
    if (remainingFilter) {
      remainingFilter.addEventListener("change", function () {
        state.filters.remaining = remainingFilter.value || "";
        applyFilterChange();
      });
    }
    var sortFilter = $("filter-sort");
    if (sortFilter) {
      sortFilter.addEventListener("change", function () {
        state.filters.sort = sortFilter.value === "requested_at" ? "requested_at" : "remaining";
        applyFilterChange();
      });
    }
    var clearFilters = $("btn-clear-filters");
    if (clearFilters) {
      clearFilters.addEventListener("click", function () {
        state.filters = { q: "", dept: "", state: "", remaining: "", sort: "remaining" };
        applyControls();
        applyFilterChange();
        showToast("info", "筛选条件已清空，回到全部在途袋次");
      });
    }
    /* 翻页带着筛选条件走：筛着「普外科」翻到第二页，看到的还是普外科的。 */
    var prev = $("pager-prev");
    if (prev) {
      prev.addEventListener("click", function () {
        if (state.page > 1) {
          state.page -= 1;
          loadChains({ silent: true });
          syncUrl();
        }
      });
    }
    var next = $("pager-next");
    if (next) {
      next.addEventListener("click", function () {
        var pages = Math.max(1, state.pages);
        if (state.page < pages) {
          state.page += 1;
          loadChains({ silent: true });
          syncUrl();
        }
      });
    }
    var refresh = $("btn-refresh");
    if (refresh) {
      refresh.addEventListener("click", function () {
        var loadingClass = refresh.getAttribute("data-loading") || "";
        refresh.classList.add(loadingClass);
        refresh.disabled = true;
        loadChains().then(function () {
          refresh.classList.remove(loadingClass);
          refresh.disabled = false;
        });
      });
    }
    var exportBtn = $("btn-export");
    if (exportBtn) {
      exportBtn.addEventListener("click", function () {
        /* 导出走 CLI（任务 40 落地《临床用血审核记录》导出），界面只做指引 */
        showToast("info", "导出请在服务端执行：python -m blood_audit.cli export");
      });
    }

    /* 错态里的处置办法：每一档错误给的是**该档真能做的事**，
       不是一句「请联系管理员」。 */
    var errorActions = $("error-actions");
    if (errorActions) {
      errorActions.addEventListener("click", function (event) {
        var target = event.target;
        var action = target && target.getAttribute("data-error-action");
        if (!action) {
          return;
        }
        handleErrorAction(action);
      });
    }

    /* 空态的下一步动作 */
    var recentClosed = $("empty-recent-closed");
    if (recentClosed) {
      recentClosed.addEventListener("click", function () {
        var filter = $("filter-state");
        if (filter) {
          filter.value = "已闭环";
          state.filters.state = "已闭环";
        }
        state.page = 1;
        loadChains().then(function () {
          showToast("info", "已切到最近已闭环的袋次");
        });
      });
    }
    var drill = $("empty-drill");
    if (drill) {
      drill.addEventListener("click", function () {
        showToast(
          "info",
          "演练模式在服务端执行：python -m blood_audit.cli drill --bags 10"
        );
      });
    }

    /* 手动重连：不等退避，立刻再试一次 */
    var reconnectBtn = $("btn-reconnect");
    if (reconnectBtn) {
      reconnectBtn.addEventListener("click", function () {
        reconnectNow();
      });
    }
    /* 视图态自检切换器：给人看的回归入口，不参与业务逻辑 */
    var card = document.querySelector(".card--table");
    var buttons = document.querySelectorAll("[data-view-target]");
    Array.prototype.forEach.call(buttons, function (button) {
      button.addEventListener("click", function () {
        var target = button.getAttribute("data-view-target");
        if (card) {
          card.setAttribute("data-view", target);
          Array.prototype.forEach.call(buttons, function (other) {
            other.classList.toggle("is-active", other === button);
          });
          Array.prototype.forEach.call(card.querySelectorAll("[data-panel]"), function (panel) {
            panel.hidden = panel.getAttribute("data-panel") !== target;
          });
        }
      });
    });
  }

  /* --- 启动 ------------------------------------------------------------- */

  function boot() {
    wire();
    /* 先读地址栏里的筛选条件：分享链接打开时看到的就该是同一批袋次 */
    readFiltersFromUrl();
    setView("loading");
    loadStages()
      .then(function () {
        return loadErrorCodes();
      })
      .then(function () {
        return loadChannels();
      })
      .then(function () {
        return loadPending();
      })
      .then(function () {
        return loadChains();
      })
      .then(function () {
        return loadRecentEvents();
      })
      .then(function () {
        connectStream();
      });
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
