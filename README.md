# 多通道聊天机器人（飞书 + QQ + 微信）

> 一套**多通道聊天机器人**：三个独立通道（飞书 / QQ / 微信）共享同一套核心（身份、权限、审计、大脑、流水线），
> 经 MCP 网关调用 65 个工具。大脑走 ACP（模型由 DSH 侧决定）或 OpenAI 兼容端点。
>
> **本仓库是独立分发版**：只含 bot 代码，不含知识库运维工具（`kb-ops`）——
> 知识库索引为可选外部工具（环境变量 `KB_PY` 指向你自己的脚本；不设时优雅跳过）。

**最后同步**：2026-12-11（自私有仓库脱敏导出，`export.sh` 可重复跑）

## 架构

```
飞书用户 ──长连接──┐
                 ├─→ botcore（共用核心）→ ACP 大脑 / MCP 网关（65 工具）
QQ 用户 ───长连接──┤
微信用户 ─扫码+轮询─┘        │
                           └→ SQLite（身份/授权/审计/待确认队列，各通道独立库）
```

- **botcore/**：共用核心——身份（`(channel, principal)` 主键）、RBAC 权限、审计、双闸门确认、限额、大脑调度、流水线
- **feishu-channel/**：飞书适配（lark-oapi 长连接 + 消息收发 + 附件解析）
- **qq-channel/**：QQ 适配（官方 Bot API v2 WebSocket 长连接）
- **wechat-channel/**：微信适配（腾讯 iLink Bot API 个人号——扫码登录 + 长轮询收 + 被动回复发；openilink-sdk-python 封装协议细节）
- **分通道存储**：三个通道各自一份 `identities.db` / `grants.db` / `pending.db`——
  QQ 用户拿不到飞书权限，微信用户也拿不到 QQ 权限，三套数据不是一套数据的三个视图

## 快速开始

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env          # 填通道凭据 + 大脑配置
cp feishu-channel/config.example.json feishu-channel/config.json
cp qq-channel/config.example.json qq-channel/config.json
cp wechat-channel/config.example.json wechat-channel/config.json
# 大脑走 ACP：模型由 DSH 决定；走 OpenAI 兼容：填 LLM_* 三个变量
python -m feishu_channel    # 或 python -m qq_channel
python wechat-channel/app.py   # 微信：首次启动扫码登录（无需预填凭据）
```

## 关键设计

| 决策 | 为什么 |
|---|---|
| 分通道独立库 | 权限隔离是硬需求——共享库意味着一个通道的漏洞波及另一个 |
| 双闸门（预演 → 确认词） | 不可逆动作（发邮件/删除）必须人工确认，机器人自主性止步于此 |
| 大脑走 ACP | 通道侧不持 LLM key——模型选择/熔断/成本治理集中在 DSH 一处 |
| 规则级联路由 | 便宜路径先行（规则能判的不调模型），判不了才升级——成本与延迟双降 |
| 规则失败回退安全侧 | 路由/分类任何失败 → 回退最严格模式——宁可严格不可宽松 |

## 边界（如实告知）

- **平台依赖**：`ocrmac`（图片 OCR）走 macOS Vision 框架、`fcntl`、launchd 常驻——
  Linux 部署需替换 OCR 与进程守护方案
- **单人维护**：无横向扩展设计；数据库为单机 SQLite
- **通道 API 变更风险**：飞书/QQ 官方 API 升级需跟版（长连接协议已各踩过一次）

## 目录

```
botcore/            共用核心（39 模块：身份/权限/审计/大脑/流水线/闸门/限额）
feishu-channel/     飞书适配
qq-channel/         QQ 适配
wechat-channel/    微信适配（iLink 个人号：扫码登录 + 长轮询）
requirements.txt    合并依赖
.env.example        凭据模板（真实 .env 不入库）
```
