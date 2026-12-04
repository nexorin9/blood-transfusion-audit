# 临床用血审核闭环系统 · 院内安装说明

> 给信息科与运维看的一份落地手册：从零到「输血科审核岗打开浏览器就看到在途袋次」，
> 全程照着敲即可。每一步都给了**能自己判断做没做成的信号**，不用靠猜。

- **交付形态**：常驻服务 + 实时界面（`python -m blood_audit.serve`），浏览器打开 `/console/` 即见在途袋次。
- **部署位置**：院内服务器（输血科或信息科机房），**内网隔离，不联公网**，字体与图标本地打包，不引 CDN。
- **运行账号**：非 root 账号 `bloodaudit`。本服务不需要任何特权。
- **凭据**：全部走环境变量，由 systemd 的 `EnvironmentFile` 或容器的 `--env-file` 注入；
  **镜像与代码里一个密钥都没有**。

---

## 1. 交付物清单

| 文件 | 用途 | 装到哪 |
|------|------|--------|
| `deploy/blood-audit.service` | systemd 单元（非 root、内网监听、优雅停机） | `/etc/systemd/system/blood-audit.service` |
| `Dockerfile` | 容器镜像（Python 3.11 slim、非 root、无密钥） | 项目根，交给 `docker build` |
| `.dockerignore` | 构建时排除凭据、运行时数据与测试物料 | 项目根 |
| `.env.example` | **全部**配置键位（每个键都标了默认值或「必填」） | `/etc/blood-audit/blood-audit.env`（改名为 `.env`） |
| `docs/install.md` | 本文件 | 随代码走，或贴到院内知识库 |

---

## 2. 前置条件

| 项 | 要求 | 说明 |
|----|------|------|
| 操作系统 | Linux（CentOS 7+ / 麒麟 V10 / 统信 UOS / openEuler） | systemd ≥ 229 的发行版可直接用本单元 |
| Python | ≥ 3.10（推荐 3.11，与镜像一致） | 发行版自带 python3 即可 |
| 数据库 | PostgreSQL ≥ 12（生产必用）/ SQLite（仅开发） | 受理台自己建表，不需要手工建 DDL |
| 网络 | 受理台服务器能访问院内 FHIR、输血科台账库、EMR、院内消息网关 | 均走内网地址 |
| 账号 | 八个凭据位 + 一个哈希盐（见第 5 节） | 缺一项服务拒绝启动，并点名该找谁要 |

**需要的权限**：建一个系统账号、建 `/opt/blood-audit` 与 `/etc/blood-audit`、
装 PostgreSQL 的一个库与一个属主账号、启一个 systemd 服务。不需要 root 常驻。

---

## 3. 安装步骤

### 3.1 建运行账号与目录

```bash
# 非 root 运行账号：系统账号、无登录 shell、无家目录内容
sudo useradd --system --home-dir /opt/blood-audit --shell /usr/sbin/nologin bloodaudit

sudo mkdir -p /opt/blood-audit /etc/blood-audit
sudo mkdir -p /opt/blood-audit/data /opt/blood-audit/logs
sudo chown -R bloodaudit:bloodaudit /opt/blood-audit/data /opt/blood-audit/logs
```

### 3.2 放代码

```bash
# 把本项目整包放到 /opt/blood-audit（git clone 或拷贝 tar 包都行）
sudo cp -r blood-transfusion-audit/* /opt/blood-audit/
sudo chown -R bloodaudit:bloodaudit /opt/blood-audit

# 确认关键文件在位
ls /opt/blood-audit/tokens.css /opt/blood-audit/src/blood_audit/serve.py
```

> `tokens.css` 是受理台的设计令牌，**必须和代码放在一起**：
> 页面样式全部走它，缺了界面会退化成浏览器默认样式（页面看着"没做完"就是这个原因）。

### 3.3 装 Python 依赖

```bash
sudo -u bloodaudit python3 -m venv /opt/blood-audit/.venv
sudo -u bloodaudit /opt/blood-audit/.venv/bin/python -m pip install --upgrade pip
sudo -u bloodaudit /opt/blood-audit/.venv/bin/python -m pip install -r /opt/blood-audit/requirements.txt

# 把本项目装进虚拟环境（可编辑模式）
#   用可编辑模式而不是复制安装，是为了让代码里的相对路径（tokens.css、
#   src/blood_audit/chain/stages.yaml）都按 /opt/blood-audit 解析——
#   复制安装时这两个路径会指到 site-packages 里去，界面样式与环节配置就都找不到了。
cd /opt/blood-audit
sudo -u bloodaudit /opt/blood-audit/.venv/bin/python -m pip install -e .

# 装完确认依赖齐了（应打印 "ok"）
/opt/blood-audit/.venv/bin/python -c "import fastapi, uvicorn, sqlalchemy, httpx, openpyxl, yaml, psycopg; print('ok')"

# 确认本项目可导入
cd /opt/blood-audit && sudo -u bloodaudit /opt/blood-audit/.venv/bin/python -c "import blood_audit; print(blood_audit.__file__)"
```

> 依赖清单里含 `pytest` 等测试工具（清单是单一真源，运行与测试共一份）。
> 院内若要求生产环境不装测试工具，在这一步之后执行
> `/opt/blood-audit/.venv/bin/python -m pip uninstall -y pytest pytest-asyncio`。

### 3.4 初始化 PostgreSQL

受理台的袋链状态与事件链落在**自己的库**里（`BLOOD_AUDIT_DB_URL`），
**不是**输血科台账库——那个是只读账号，本产品要写自己的状态。

```bash
# 1) 建属主账号与库（口令由院内按口令策略定，不要写进 shell 历史）
sudo -u postgres psql -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE bloodaudit LOGIN PASSWORD '由院内口令策略生成';
CREATE DATABASE blood_audit OWNER bloodaudit ENCODING 'UTF8';
REVOKE ALL ON DATABASE blood_audit FROM PUBLIC;
GRANT CONNECT ON DATABASE blood_audit TO bloodaudit;
SQL

# 2) 权限落到 schema 上（PG15+ 的 public schema 默认已收紧，再补一刀）
sudo -u postgres psql -d blood_audit -v ON_ERROR_STOP=1 <<'SQL'
GRANT ALL ON SCHEMA public TO bloodaudit;
SQL

# 3) 连通性验证（能查到版本号就算通）
psql "postgresql://bloodaudit:口令@127.0.0.1:5432/blood_audit" -c "select version();"
```

**表不用手工建**：服务首次启动时会自动建出袋链状态、事件链、幂等台账、
写回待办、准入拒收台账这几张表（`create_all`，幂等，重复启动不报错）。

> 院内若要求「生产库不许应用自己建表」，改为由 DBA 预先执行一次
> `python -m blood_audit.serve --check-only` 之外的建表流程，或用
> `Base.metadata.create_all(engine)` 在受控窗口里跑一次后再收回 DDL 权限。

### 3.5 填凭据

```bash
sudo cp /opt/blood-audit/.env.example /etc/blood-audit/blood-audit.env
sudo chmod 600 /etc/blood-audit/blood-audit.env
sudo chown root:root /etc/blood-audit/blood-audit.env
sudo vi /etc/blood-audit/blood-audit.env
```

把下面九项**填上**（`.env.example` 里标着【必填】的就是它们）：

| 键位 | 填什么 | 找谁要 |
|------|--------|--------|
| `FHIR_BASE_URL` | 院内 FHIR 服务器地址，如 `https://fhir.hospital.local/fhir/R5` | 信息科接口岗 |
| `FHIR_CLIENT_TOKEN` | FHIR 客户端令牌 | 信息科接口岗 |
| `BLOOD_DB_DSN` | 输血科台账库只读连接串 | 信息科数据库管理员 |
| `BLOOD_DB_USER` / `BLOOD_DB_PASSWORD` | 台账库只读账号与口令 | 信息科数据库管理员 |
| `EMR_BASE_URL` | 电子病历写回地址 | 电子病历系统接口岗 |
| `EMR_API_TOKEN` | 写回令牌 | 电子病历系统接口岗 |
| `WECOM_WEBHOOK` | 院内消息群机器人 webhook | 信息科 / 行政 |
| `BLOOD_REF_SALT` | 脱敏哈希盐，**院内自定并长期固定**（换盐会让历史 `patient_ref` 全变） | 信息科运维 |

顺手把这一项也改成生产值：

```dotenv
BLOOD_AUDIT_DB_URL=postgresql+psycopg://bloodaudit:口令@127.0.0.1:5432/blood_audit
BLOOD_CONSOLE_BASE_URL=http://127.0.0.1:8080/console/
BLOOD_INBOX_DIR=/opt/blood-audit/data/inbox
```

> 其余键位都有默认值，**不动也能跑**；要改时看第 9 节速查表。
> 单元文件里监听地址用 `BLOOD_BIND_HOST` / `BLOOD_BIND_PORT`（systemd 单元的 `Environment=` 给默认值）。

### 3.6 启动前自检

```bash
sudo -u bloodaudit bash -c 'set -a; . /etc/blood-audit/blood-audit.env; set +a; \
  cd /opt/blood-audit && /opt/blood-audit/.venv/bin/python -m blood_audit.cli selfcheck'
```

- 退出码 `0` = 凭据齐了；
- 退出码 `2` = 输出里会**逐项点名缺哪个键、该从哪个系统取**，照着要就行。

> systemd 单元里的 `ExecStartPre` 也会跑同一句自检，所以这一步过了，服务才起得来。
> 这一步不过，服务起不来是**故意的**——宁可起不来，也不要带着空凭据上岗。

### 3.7 装 systemd 单元并启动

```bash
sudo cp /opt/blood-audit/deploy/blood-audit.service /etc/systemd/system/blood-audit.service
sudo systemctl daemon-reload
sudo systemctl enable blood-audit     # 开机自启
sudo systemctl start blood-audit
sudo systemctl status blood-audit --no-pager
```

`status` 里看到 `Active: active (running)` 就算起来了。

### 3.8 容器部署（另一种装法）

院里有容器平台、或不想在宿主机上装 Python 时用这条：

```bash
# 构建
cd /opt/blood-audit && docker build -t blood-audit:0.1.0 .

# 运行：凭据仍然从宿主机文件注入，镜像里没有密钥
sudo mkdir -p /srv/blood-audit/data /srv/blood-audit/logs
docker run -d --name blood-audit \
    --env-file /etc/blood-audit/blood-audit.env \
    -p 8080:8080 \
    -v /srv/blood-audit/data:/app/data \
    -v /srv/blood-audit/logs:/app/logs \
    --restart unless-stopped \
    blood-audit:0.1.0

# 看日志与健康状态
docker logs -f blood-audit
docker inspect --format '{{.State.Health.Status}}' blood-audit
```

> **数据卷别忘了挂**：`/app/data`（袋链状态库 + 床旁投递目录）与 `/app/logs`（告警出站日志）
> 不挂出来，容器一删，审核记录与告警留痕一起没了。
> 端口：容器内固定 8080，宿主机端口由 `-p` 决定。

---

## 4. 验收清单

起完服务后按这五条验一遍，全过才算装好：

```bash
# 1) 健康检查返回 200
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/healthz

# 2) 受理台首屏可打开（HTML，不是 404）
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/console/

# 3) 设计令牌能取到（取不到界面会没样式）
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/tokens.css

# 4) 指标端点可读，且不含袋号
curl -sS http://127.0.0.1:8080/metrics | head -20

# 5) 浏览器打开 http://<服务器内网IP>:8080/console/ 能看到受理台首屏
```

| 验收项 | 期望 |
|--------|------|
| `/healthz` | `200`，响应头带 `x-request-id` 与 `x-elapsed-ms` |
| `/console/` | `200`，页面渲染出受理台骨架 |
| `/tokens.css` | `200`，内容含 `--color-primary` |
| `/metrics` | `200`，含 `blood_audit_queue_depth` 等四类指标，**标签里没有袋号** |
| 开机自启 | `systemctl is-enabled blood-audit` → `enabled` |

---

## 5. 常见故障排查

### 5.1 端口占用

**现象**：`systemctl start` 报 `Address already in use`；或启动日志里 uvicorn 报
`[Errno 98] Address already in use`。

```bash
# 看谁占着
sudo ss -lntp | grep 8080
# 或
sudo lsof -nP -iTCP:8080 -sTCP:LISTEN
```

**处置**（三选一）：

| 做法 | 怎么做 | 适用 |
|------|--------|------|
| 换端口 | 改单元里的 `Environment=BLOOD_BIND_PORT=8090`，`systemctl daemon-reload && systemctl restart blood-audit` | 端口被别的院内系统占了 |
| 换地址 | 前面已有 nginx 反代时改成 `BLOOD_BIND_HOST=127.0.0.1`，由 nginx 统一对外 | 只允许本机访问 |
| 停掉占位的 | 确认是本产品的旧实例残留再停：`sudo systemctl stop blood-audit` | 升级后忘停旧进程 |

```bash
# 改完必须 reload 才生效
sudo systemctl daemon-reload && sudo systemctl restart blood-audit
```

### 5.2 凭据缺失

**现象**：服务起不来，日志里是

```
配置自检不通过：缺 N 项必填凭据，拒绝启动。
  - FHIR_CLIENT_TOKEN（FHIR 客户端令牌）：未设置 → 请从院内 FHIR 服务器（信息科接口岗）取
  - WECOM_WEBHOOK（院内消息群机器人地址）：未设置 → 请从院内消息群（信息科 / 行政）取
```

**处置**：按输出里点名的**系统**去要值，填进 `/etc/blood-audit/blood-audit.env`，
再 `systemctl restart blood-audit`。**不要**为了绕开报错去改代码或换启动参数。

| 现场情形 | 处置 |
|----------|------|
| 院内暂时拿不到正式接口账号 | 设 `BLOOD_START_MODE=degraded`，只用床旁投递这一条路，屏上会标「降级中」；**别**把生产跑成长期降级 |
| 只想先看看服务起不起来 | `BLOOD_START_MODE=check`，只跑自检打印报告，不起服务 |
| 怀疑是环境变量没注入 | `sudo systemctl show blood-audit --property=Environment` 看注入结果；单元里 `EnvironmentFile=` 路径写错也会这样 |

### 5.3 数据库连不上

**现象**：日志里 `E` 开头的连接错误，或 `/healthz` 报状态异常。

```bash
# 1) 先分清是"连不上"还是"连上了但没权限"
psql "postgresql+psycopg://bloodaudit:口令@127.0.0.1:5432/blood_audit" -c "select 1;"

# 2) 看 PostgreSQL 自己在说什么
sudo tail -50 /var/log/postgresql/postgresql-*-main.log

# 3) 看本服务看到什么
sudo journalctl -u blood-audit -n 100 --no-pager
```

| 报错关键字 | 原因 | 处置 |
|------------|------|------|
| `could not connect to server` / `Connection refused` | PostgreSQL 没起、端口不对、或被防火墙挡 | `sudo systemctl status postgresql`；确认 `BLOOD_AUDIT_DB_URL` 里的端口；确认 `listen_addresses` 与 `pg_hba.conf` 放行了本机 |
| `password authentication failed` | 口令不对 | 核对 `.env` 里的口令；必要时 `sudo -u postgres psql -c "ALTER ROLE bloodaudit PASSWORD '新口令';"` |
| `database "blood_audit" does not exist` | 库没建 | 回 3.4 节建库 |
| `no schema has been selected` / `permission denied for schema public` | PG15+ 默认收紧了 public schema | 执行 3.4 节第 2 步的 `GRANT ALL ON SCHEMA public TO bloodaudit;` |
| `could not translate host name` | 主机名解析不了 | 用 IP，或在 `/etc/hosts` 里写死 |
| `too many connections` | 连接数打满 | 调 `max_connections`，或核对是否有多个实例重复起 |

> **开发库 vs 生产库**：默认 `BLOOD_AUDIT_DB_URL` 是 SQLite（`sqlite:///data/blood_audit.db`）。
> 生产必须改成 PostgreSQL 连接串，否则多进程部署时 SQLite 的写锁会成为瓶颈
> （`spec.md`「部署与集成」一节记了压测口径）。

### 5.4 界面没样式 / 样式不全

**现象**：页面能开，但长得像没上色的表格。

```bash
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/tokens.css
```

- 返回 `404`：`tokens.css` 没跟代码放在一起（第 3.2 步），或要显式配 `BLOOD_TOKENS_PATH`；
- 返回 `200` 但页面还是没样式：浏览器缓存，清一次缓存再看。

### 5.5 时间对不上

**现象**：漏环判定、时限全乱。

```bash
timedatectl              # 看系统时区
sudo timedatectl set-timezone Asia/Shanghai
```

服务按院内本地时间判时限，机器时区不是 `Asia/Shanghai` 时，所有环节的剩余时间都会偏。

### 5.6 磁盘满了 / 日志涨太快

```bash
sudo du -sh /opt/blood-audit/data /opt/blood-audit/logs
sudo journalctl --disk-usage
```

- `data/` 涨：袋链状态库与投递目录，按院内的数据留存制度定期归档（**不要**直接删，
  事件链是审核底稿的证据）；
- `logs/` 涨：`BLOOD_NOTIFY_LOG` 是告警出站的 JSON 行日志，按院内日志留存期滚动。

---

## 6. 升级与回滚

```bash
# 升级前先备份状态库与配置
sudo -u postgres pg_dump blood_audit > /srv/backup/blood_audit-$(date +%F).sql
sudo cp /etc/blood-audit/blood-audit.env /srv/backup/blood-audit.env.bak

# 换代码
sudo systemctl stop blood-audit
# （替换 /opt/blood-audit 下的代码，注意保留 data/ 与 logs/）
sudo systemctl start blood-audit
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/healthz
```

- **表结构**：服务启动时按需新增缺失的表与列，不删旧表——回滚时旧版本的表还在。
- **回滚**：把上一版代码放回 `/opt/blood-audit` 再 `systemctl start` 即可；
  若上一版启动失败，多半是配置被改过，用 `/srv/backup/blood-audit.env.bak` 还原。

---

## 7. 安全边界

- **不联公网**：只连院内 FHIR、输血科台账库（只读）、EMR、院内消息网关；不接 LIS 检验，不出公网。
- **不落患者可识别明细**：患者姓名与住院号仅随行透传用于人工核对，落库只存
  `patient_ref`（住院号后 4 位 + 稳定哈希），不进明细表、不建索引、不进统计口径。
- **凭据只在环境变量**：代码、单元文件、镜像里都没有密钥；`/etc/blood-audit/blood-audit.env`
  权限 0600，属主 root。
- **非 root 运行**：systemd 单元与容器都以 `bloodaudit` 账号跑；单元开了
  `ProtectSystem=strict` + `NoNewPrivileges` 等加固项。
- **只读账号不写库**：`BLOOD_DB_*` 是输血科台账库的**只读**账号，取数只发 SELECT；
  受理台写的是自己的 `BLOOD_AUDIT_DB_URL` 库。

---

## 8. 排查用的三个命令

```bash
# 启动自检：缺哪几项、该从哪个系统取
sudo -u bloodaudit /opt/blood-audit/.venv/bin/python -m blood_audit.cli selfcheck

# 看服务日志（最近 100 行）
sudo journalctl -u blood-audit -n 100 --no-pager

# 看实时指标（队列深度 / 超时率 / 通道失败率 / 回写积压）
curl -sS http://127.0.0.1:8080/metrics
```

---

## 9. 配置键位速查

完整键位见 `.env.example`（每个键都标了默认值或【必填】）。这里列最常改的几项：

| 键位 | 默认值 | 什么时候改 |
|------|--------|-----------|
| `BLOOD_BIND_HOST` / `BLOOD_BIND_PORT` | `0.0.0.0` / `8080` | systemd 单元的 `Environment=`；端口占用时改 |
| `BLOOD_AUDIT_DB_URL` | `sqlite:///data/blood_audit.db` | 生产改 PostgreSQL 连接串 |
| `BLOOD_START_MODE` | `full` | 拿不到正式接口账号时临时设 `degraded`（只用床旁投递） |
| `BLOOD_INGEST_MODE` / `BLOOD_INGEST_FALLBACK` | `fhir` / `file` | 首选取数形态与兜底形态 |
| `BLOOD_INBOX_DIR` | `data/inbox` | 床旁投递目录（生产指到 `/opt/blood-audit/data/inbox`） |
| `BLOOD_DUTY_TABLE` | 用随包分发的那份 | 院内自定排班表时指向它（YAML） |
| `BLOOD_ADMISSION_CAPACITY` / `BLOOD_EMERGENCY_CAPACITY` | `200` / `60` | 输血科核定承接能力后改 |
| `BLOOD_MISSED_SWEEP_SECONDS` | `60` | 漏环巡检节拍（秒），改小了告警更及时但更吵 |
| `BLOOD_REF_SALT` | 无 | **上线前定死**，之后不得更换 |
| `BLOOD_TOKENS_PATH` | 自动找项目根那份 | 令牌文件不在项目根时显式指过去 |

> 改完 `.env` 一定要 `sudo systemctl restart blood-audit` 才生效——进程只读启动时的环境变量，
> 不读 `.env` 文件本身。
