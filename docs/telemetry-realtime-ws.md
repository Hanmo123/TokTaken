# TokTaken 30 分钟实时流与双通道 WebSocket 复用架构规范

本文定义 TokTaken 面向 **近 30 分钟实时看板（`OverviewRealtime`）** 与 **按请求次数计费 CDN 场景** 的全链路轻量化实时遥测规范，涵盖极简请求级上报契约、35 分钟内存环形存储、服务端双通道 WebSocket 网关、本机按需单实例复用器（`toktaken relay`）以及前端单连接推送机制。

---

## 1. 设计背景与目标

1. **消除按轮次（Turn）上报的天然滞后性**：
   - 长周期编码任务单轮 Turn 常持续 10～30 分钟、包含数十次模型请求与工具调用；若仅在 Turn 结束（`Stop` / `agent_end` / `session.idle`）上报，实时柱状图在任务执行期间完全静止。
2. **适配按 HTTP 请求数计费、WebSocket 按流量计费的 CDN 成本模型**：
   - 传统前端每 15 秒轮询单标签页每天产生 `5,760` 次 CDN HTTP 请求；高频单步 HTTP `POST` 上报同样显著放大请求次数。
   - 通过 **服务端双通道 WebSocket + 本机按需单实例本地复用器（`relay.sock`）**，将全机多窗口、多 Harness 的实时请求脉冲与完结 Turn 落库统一复用到每个上游 **1 条 WebSocket 长连接**，前端单标签页跨工作区切换也仅复用 **1 条 WebSocket 长连接**，把单用户日均 CDN HTTP 请求次数压降至 `< 10` 次。
3. **与持久 OLAP 平面（PostgreSQL / Apache Doris）彻底解耦**：
   - 实时脉冲流不写入 `telemetry_requests` / `telemetry_turns` 事实表，避免 PostgreSQL 多索引写放大与 Apache Doris 高频小批次 `TOO_MANY_VERSIONS` Compaction 问题；持久分析面得以裁撤 `1m` 预聚合表，收敛为 `1h` + `1d` 两级（参见 [`docs/telemetry-rollups.md`](telemetry-rollups.md)）。

---

## 2. 极简请求级协议与字段裁剪

近 30 分钟实时看板（`OverviewRealtimeCard`）仅消费 `1m` 分桶 Token 总量、预估 USD 金额以及按设备 / 成员 / 项目的每分钟最新值、中位数、最大值与活跃分钟数。

### 2.1 保留与裁剪原则

- **保留的最小字段（`TelemetryRealtimeIngestInput`）**：
  - 批次级：`harness?`、`projectKey?`
  - 请求级（`1..100` 条）：`requestId`（幂等/流式覆盖键）、`model`、`inputTokens`、`outputTokens`（含思维链）、`cacheReadTokens?`、`cacheWriteTokens?`、`occurredAt?`
  - 设备与归属上下文（`deviceId`、`ownerUserId`、`organizationId`）直接由服务端在握手/请求头鉴权后绑定，不在包体重复传输。
- **刻意裁剪的内容**：
  - 裁剪 `turnId`、`parentTurnId`、`cacheWriteTiers`、`reasoningTokens` 拆分、`durationMs`、`ttftMs`、`status`、`stopReason`、`provider`、`reasoningEffort`、`tags`；
  - 实时脉冲在客户端不落盘 `DiskSpoolStore`，不阻塞宿主 Agent，失败快速降级或静默跳过（由 Turn 结束时的持久落库兜底对齐）。

---

## 3. 服务端架构（`@toktaken/api`）

### 3.1 60 秒设备密钥内存鉴权缓存与节流心跳

- `DeviceAuthService` 维护 60 秒内存 LRU 缓存（按 `keyHash` 索引）并对 `devices.last_seen_at` 做每设备 60 秒节流异步更新，使高频上报热路径实现 **0 次数据库查询与写入**。
- 当设备执行 `updateDevice`、`rotateDeviceKey`、`revokeDevice`、`deleteDevice` 时立即失效缓存；涉及密钥轮换、吊销或删除时主动断开该设备活跃的 `/api/v1/ws/ingest` 连接（关闭码 `4001`）。

### 3.2 35 分钟内存实时存储（`RealtimeTelemetryStoreContract`）

- 默认由单机内存实现 `MemoryRealtimeTelemetryStore` 承载（未来多副本水平扩展可无缝切换 Redis 实现），保留窗口 **35 分钟**，每 60 秒自动清理过期项。
- **写入即固化整数 `costNanoUsd`**：收到请求时立即通过 `ModelPricingService.estimateUsageCostNano()` 计算整数 `costNanoUsd`（`1 USD = 10^9` Nano-USD），按 `ownerUserId -> Map<"${deviceId}\0${requestId}", Entry>` 幂等 Upsert（流式更新或重试直接覆盖，绝不翻倍）。
- **与 Turn 落库无感对齐**：
  - `TelemetryIngestService.ingestTurn` 与 `ingestTurnBatch` 入库成功后，将其中近 35 分钟内的请求（复用已算好的 `costNanoUsd`）按同一 `(deviceId, requestId)` 同步 Upsert 至 `RealtimeTelemetryStoreContract`；
  - `DeviceService.deleteDevice` 同步调用 `evictByDevice(deviceId)` 即刻清零该设备实时指标；
  - 服务冷启动时通过 `TelemetryStoreContract.queryRecentRealtimeSeeds()` 从 `telemetry_requests` 一次性预热近 35 分钟种子，避免进程重启后实时柱状图短暂空白。

### 3.3 双通道 WebSocket 网关与 HTTP 降级兜底

挂载于同一 HTTP Server `upgrade` 事件，共享端口与 CDN 域名：

1. **上报通道 `wss://<host>/api/v1/ws/ingest`**：
   - `Upgrade` 握手通过 `Authorization: Bearer <deviceKey>`（或 `X-TokTaken-Device-Key`）完成一次性鉴权。
   - 同时承载 `{ type: 'realtime', payload }` 实时脉冲帧与 `{ type: 'turns', seq, turns }` 完结 Turn 落库帧（返回 `turns_ack` / `turns_error`）。
   - 同时提供无状态 `POST /api/v1/ingest/realtime`（`204 No Content`）与 `POST /api/v1/ingest/turns/batch`，当客户端所处网络代理拦截 WebSocket Upgrade 时自动无缝回退 HTTP。
2. **看板推送通道 `wss://<host>/api/v1/ws/realtime`**：
   - `Upgrade` 握手复用浏览器 `web` Session Cookie 鉴权。
   - 单条连接支持 `{ type: 'subscribe' | 'unsubscribe', scope: 'personal' | 'organization', organizationId? }` 动态切换工作区，无需重新握手。
   - 当 `RealtimeTelemetryStoreContract` 中某 `ownerUserId` 数据变更时，网关按 200ms 防抖向订阅了该用户个人视图或所属组织视图的连接推送最新 `OverviewRealtimeResponse` 快照。

---

## 4. 客户端单实例复用器与五类 Harness 接入

### 4.1 按需单实例本地复用器（`toktaken relay`）

- 全机所有窗口与所有 Harness 共享同一个本地 Unix Domain Socket（`<stateDir>/relay.sock`，超长路径自动哈希缩短至系统临时目录以兼容 104 字节 `sun_path` 限制；Windows 使用 Named Pipe `\\.\pipe\toktaken-relay-<hash>`）。
- **多上游单连接复用**：Relay 为 `config.upstreams` 中每个已启用上游仅维护 **1 条 WebSocket 连接**，对收到的实时请求做 **2 秒内存微批合并**（同 `requestId` 去重覆盖），并同步承载本地 `DiskSpoolStore` 的完结 Turn 批量冲刷。
- **CDN 保活与闲置自毁**：活跃连接每 **45 秒** 发送一次轻量 Ping 帧防止 CDN 60～100 秒空闲断连；当连续 **15 分钟** 无任何本地上报或冲刷活动时，主动优雅关闭 WebSocket、清理 Socket 文件并退出进程（闲时 **0 本地驻留进程、0 服务端连接**）。

### 4.2 各 Harness 原生实时触发方式（零文件轮询进程）

| Harness | 实时脉冲触发点 | Turn 完结落库触发点 | 轻量化机制 |
| --- | --- | --- | --- |
| **OpenCode** | V2 订阅 `session.step.ended` 和带用量的 `session.step.failed`，兼容旧版 `message.updated` | `session.idle` / `session.execution.*` | 进程内 1.5s 内存微批直写 `relay.sock`，零子进程、零 SQLite 读取 |
| **Pi** | 扩展监听 `message_end` | `agent_end` / `session_shutdown` | 进程内 1.5s 内存微批直写 `relay.sock`，零子进程、零文件重扫 |
| **Antigravity** | `PostInvocation` 钩子 | `Stop` 钩子 | 独立 `byteOffset` 增量读取 `transcript.jsonl` 新增行，完全跳过 SQLite |
| **Claude Code** | `PostToolUse` 钩子（3s Shell 冷却 + 后台 `&`） | `Stop` / `SubagentStop` / `SessionEnd` | 3s 门禁过滤并发工具风暴，按 `byteOffset` 增量读取主/子代理 JSONL |
| **Codex** | `PostToolUse` 钩子（3 秒冷却，后台上报） | `Stop` / `SubagentStop` / `SessionEnd` | 3s 门禁 + `byteOffset` 增量读取 rollout JSONL `token_usage_record` |

### 4.3 运行入口与插件发现

通过 npx 安装或更新时，CLI 将运行文件及依赖复制到本机状态目录下的 `runtime/<版本>/`，验证能启动后才写入插件配置。清理 npm 缓存不会移除该副本。运行 `toktaken doctor` 可检查副本能否启动。若旧配置仍指向 npx 缓存，升级 CLI 后执行 `toktaken update --force` 重新安装已启用的插件。仅通过 npx 使用 CLI 时，将命令中的 `toktaken` 替换为 `npx @toktaken/harness-cli@latest`。首次配置时，Codex 需要主动勾选。仅有 skills 等共享配置目录的 Claude Code 和 Pi 也不会默认选中。

OpenCode V2 从 `plugins/` 自动发现插件。升级时会从 `opencode.json` 清除旧的单文件注册项。重启 OpenCode 或执行 `opencode reload` 后生效。`session.step.started` 提供模型，结束或失败事件提供用量。实时请求和 SQLite 历史同步均以会话 ID 和助手消息 ID 组成请求 ID。

### 4.4 Codex 自动上报与钩子授权

每台设备都需要单独批准 [Codex 钩子](https://developers.openai.com/codex/hooks/)。如果 `toktaken sync all` 能补报历史会话，新对话却没有用量，请在该设备运行 `toktaken doctor`。历史同步直接读取本地会话，成功同步不能证明钩子已生效。

在 Windows 上，`setup` 和 `doctor` 优先使用 `PATH` 中的 `codex.exe`。如果找不到，TokTaken 会通过 Windows PowerShell 查询当前用户安装的 Codex 桌面应用，尝试使用其内置的 `app\resources\codex.exe`。即使普通终端无法直接运行 `codex`，也可以用这种方式审核钩子。TokTaken 不会修改 `PATH`。如果系统策略禁止查询或桌面应用未提供可用的 CLI，请按下方说明手动审核。

1. 运行 `toktaken setup`，核对 Harness 选择页的上报说明。勾选 Codex 并按 Enter 即同意安装本地插件并批准本机四条命令，不再弹出第二次授权。工具调用后（`PostToolUse`）增量上报，回合、子代理和会话结束（`Stop`、`SubagentStop`、`SessionEnd`）处理完成轮次。读取本机会话，向已启用的服务器发送模型、Token、耗时和项目、会话标识等用量信息，不发送对话正文。登录与历史同步仍单独选择。
2. 共享同一 `CODEX_HOME` 的 App 和 CLI 使用同一个 `toktaken@toktaken-reporter`。macOS 优先使用 App 随附的 Codex。向导通过 app-server 注册专用本地市场并安装插件，核验来源、事件、命令、脚本内容后仅合并待授权项，随后重新读取。旧版 TokTaken 用户钩子在新插件安装验证后移除，其他命令保留。无法确认来源或被禁用时请先检查配置。尚未完整授权的安装默认不选，未勾选保留现状。完整授权后取消勾选会卸载。
3. 单独执行 `toktaken install codex` 或 `toktaken update codex` 不会新增授权。找不到可用的 Codex 时只能注册旧版用户钩子，安装 Codex 后请重新运行 setup。插件接口不受支持时请升级 Codex。核验失败时在 Codex CLI 的 `/hooks` 或桌面端「设置 → Hooks」核查。使用 `toktaken uninstall codex` 卸载插件及其本地市场，同时撤销该插件四个事件的信任，保留显式禁用状态。
4. 重启 Codex，运行 `toktaken doctor`。看到 `[REVIEW] codex` 时，按提示检查未批准、已变更、已禁用或无法核实的命令。看到 `[OK] codex` 后，新建一次包含工具调用的对话，在看板核对实时用量和已完成轮次。本地诊断无法证明服务器已收到数据。

如需补报本机仍有记录的历史轮次，可先用 `toktaken sync codex --dry-run` 检查范围，再执行 `toktaken sync codex`。历史同步无法重放当时的实时脉冲。

### 4.5 Windows 钩子

Antigravity CLI 通过 `cmd.exe` 调用 Node 运行 `PostInvocation` 和 `Stop`。前者在后台发送实时用量，后者等待整轮用量入队。

Windows 版 Codex 通过 PowerShell 执行钩子。安装器使用 `&` 调用 Node 的绝对路径，运行插件内的 `toktaken-codex-hook.mjs`。事件数据通过标准输入传递，无需安装 Bash。macOS 和 Linux 继续使用原有的 Shell 脚本。Codex 的 `SessionEnd` 超时为 3 秒，其余事件为 15 秒。

如果旧版在 Windows 上报 `Unexpected token 'PostToolUse'`，请先升级到包含修复的 CLI，再运行 `toktaken update codex`。遇到无法核实的旧命令时，先在设置中检查并移除对应的 TokTaken 旧项，再按上节步骤安装。钩子返回 `{}` 仅表示允许 Codex 继续运行。

### 4.6 进度和批次

有实时用量时，CLI 收到本地中继的接收确认后才保存文件读取进度。该确认只覆盖本机接收，不能保证上游已收到数据。历史同步用文件修改时间和最后一个有效事件时间中较晚的时间判断 Codex 未完成回合是否空闲满 10 分钟。此前已产生的 `:cont:` 续段仍按独立回合统计。

历史上报每批最多 50 个回合，按 UTF-8 JSON 请求体 512 KiB 预先分批。遇到 HTTP 413 时只对被拒的批次二分重试。单个回合保持完整，若仍过大，按单回合失败规则处理。

---

## 5. 前端看板单连接推送与可见性保活（`@toktaken/web`）

- `RealtimeTelemetryWsManager` 在单个浏览器标签页内维护唯一一条 `/api/v1/ws/realtime` 连接，切换个人/组织工作区通过发送 `subscribe` / `unsubscribe` 帧复用同一连接，并将收到的 `snapshot` 直接写入 TanStack Query 缓存（`queryClient.setQueryData`）。
- **取消固定 15s HTTP 轮询**：连接正常时 HTTP 轮询完全关闭（首屏优先等待 1.5s 内到达的首帧 WS `snapshot`，实现 0 额外 `GET` 请求）；仅当 WS 握手失败进入 `fallback` 模式时才自动启用 30s 低频 HTTP 轮询兜底。
- **标签页可见性节能**：仅在 `document.visibilityState === 'visible'` 时每 45s 发送保活 Ping；标签页切入后台满 **3 分钟** 自动断开 WebSocket，切回前台时立即重连拉取最新快照。
