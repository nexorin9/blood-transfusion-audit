# 临床用血审核闭环系统 · 容器镜像
#
# 构建（在项目根目录执行）：
#     docker build -t blood-audit:0.1.0 .
#
# 运行（凭据从**运行时**注入，镜像里一个密钥都没有）：
#     docker run -d --name blood-audit \
#         --env-file /etc/blood-audit/blood-audit.env \
#         -p 8080:8080 \
#         -v /srv/blood-audit/data:/app/data \
#         -v /srv/blood-audit/logs:/app/logs \
#         --restart unless-stopped \
#         blood-audit:0.1.0
#
# 端口：容器内 8080，宿主机端口由 -p 决定（默认映射 8080:8080）。
# 数据卷：/app/data（袋链状态库 + 床旁投递目录）与 /app/logs（告警出站日志）
#         必须挂出来，否则容器一删，审核记录与告警留痕一起没了。
#
# **容器内不含任何密钥**：下面的 ENV 只有非敏感默认值；
# 八个凭据位全部由 `--env-file` 或编排平台的 secret 注入。

FROM python:3.11-slim

# 时区与中文环境：日志时间戳与院内习惯对齐，GB18030 投递表解码也需要 locale
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Asia/Shanghai \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    PYTHONPATH=/app/src \
    BLOOD_TOKENS_PATH=/app/tokens.css

# curl 不装：健康检查用 Python 自己发请求，少一层依赖
RUN apt-get update \
    && apt-get install -y --no-install-recommends tzdata \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 依赖单独一层：改代码不重装依赖，镜像层缓存才用得上。
# 说明：requirements.txt 把运行依赖与测试依赖放在同一份清单里（单一真源），
#       因此镜像内也会带上 pytest。体量很小（数 MB），换来的是「装什么、
#       跑什么」只有一处说了算；院内若要求镜像内不含测试工具，
#       在这里加一行 pip uninstall -y pytest pytest-asyncio 即可。
COPY requirements.txt /app/
RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements.txt

# 代码与配置：令牌文件在项目根（受理台按 src/ 的上两级找 tokens.css）
COPY src/ /app/src/
COPY tokens.css /app/tokens.css

# 非 root 运行：容器内不需要任何特权
RUN useradd --system --uid 10001 --home-dir /app --shell /usr/sbin/nologin bloodaudit \
    && mkdir -p /app/data /app/logs \
    && chown -R bloodaudit:bloodaudit /app
USER bloodaudit

VOLUME ["/app/data", "/app/logs"]

EXPOSE 8080

# 健康检查打 /healthz；起停宽限留够（首轮要建表 + 装巡检）
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=4).status == 200 else 1)"

# 默认前台运行；容器编排要后台时用 docker run -d 或编排平台的 restartPolicy
ENTRYPOINT ["python", "-m", "blood_audit.serve"]
CMD ["--host", "0.0.0.0", "--port", "8080"]
