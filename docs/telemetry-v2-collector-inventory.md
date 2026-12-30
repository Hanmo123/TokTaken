# Telemetry V2 采集器身份与时间清单

本次静态核查基于 `e74c5b1` 的实际调用链。下文的包名均指 `packages/harness-<包名>/src/`，行号对应接线前的代码。S、T、P、R、K 分别代表 `sessionId`、`turnId`、`parentTurnId`、`requestId`、`projectKey`。冒号、连字符和固定英文片段是拼接内容。未单列的缺失、重复和缩短规则见公共处理。

## 判定

(a) 比较脉冲生成时可用的 S、R 与完结及历史重扫的原始逻辑值。(b) 比较同一条持久化记录的毫秒时间，包含重读日志、换通道和重试。脉冲只进内存，下表单独说明其时间差异。条件成立时要求来源字段一致、源记录已经完整且没有触发公共的重复后缀分支。

| 入口 | (a) S 和 R 是否一致 | (b) T 和 R 的时间是否逐毫秒一致 |
|---|---|---|
| Claude Code | 有条件。需 Hook 会话与文件名一致且有消息 ID。缺失时 UUID 或增量偏移对不上行号 | 无保证。缺时间会取当前时间，流式追加可改变末次时间 |
| Codex | 有条件。需同一会话及显式 response_id。无 ID 或 token_count 分支不一致 | 无保证。缺时间、提前完结、后到终止事件会改变结果 |
| Antigravity | 同一会话目录及 step_index 一致时相同 | 否。Stop 时钟和可变的 SQLite 补充信息会影响两种时间 |
| DeepSeek | 无实时入口。相同源日志重扫一致 | 是。已结算记录只用事件及流时间 |
| OpenClaw 原生插件、手动 Hook、历史 | 有条件。插件需与存储使用同一会话和消息条目 ID。手动 Hook 与历史共用解析器 | 否。插件使用回调时钟，历史缺时间也可用当前时间 |
| OpenCode | 插件事件与 SQLite 的会话、消息主键相同时相同。缺 ID 的事件跳过 | 同一完整数据库快照通常一致。缺时间或工具结束信息后到时无保证 |
| Pi | 有条件。需会话相同且 responseId 或回退 ID 相同 | 缺时间时无保证，脉冲时间通常是起点 |
| CLI 历史同步、Hook | 沿用采集器结果。Hook 的脉冲没有独立 S | 沿用采集器和公共清洗的结果 |
| Reporter、队列、死信 | 完结路径还会补齐、缩短并给重复 R 加后缀，脉冲没有同样的补齐 | 有效已保存载荷重试一致。重新清洗无效时间和重扫替换例外 |
| Relay | 不生成 S。按 R 覆盖，无法重建缺失的会话上下文 | 正常转发保留输入时间，后到的脉冲可覆盖前值 |
| WebSocket、HTTP | 同一载荷保持一致，无法弥补上游差异 | 相同合法完结载荷一致。内存脉冲缺时间或时间过晚时受服务端时钟影响 |

**接线前的共同障碍**　`packages/shared/src/telemetry/realtime.ts:20-47` 的实时项只有 R、用量、模型和可选时间，批次只有 Harness、K 和请求列表。所有实时入口均未独立传 S、T、P。即使表中 (a) 成立，也必须在丢失 S 之前用完整的 S 和 R 生成请求摘要。现有 R 可以含多个冒号或已被缩短，不能可靠地从中拆出 S。

## 公共处理与落库口径

- `core/normalizer.ts:130-222` 从 workspace 列表、cwd 寻找 Git 根，优先 origin 仓库路径，否则根目录名，再回退目录末级名。返回前截到 128 个 UTF-16 单元。重新读取时 Git 配置、目录可见性、Hook 提供的 cwd 都可能不同。
- `core/normalizer.ts:233-279,346-366,429-461` 对无 NUL 的 ID 去首尾空白。S 缺失补 `unknown-session`，T 缺失补 `S:turn`，P 缺失省略。S、T、P、R 使用 `boundIdentifier(..., 128)`。超长时用短前缀加 `:h:` 和 SHA-256 前 24 位 hex，或 `h:` 加前 32 位。NUL 分支保留清理后的前缀并摘要原值。K 在清洗时也被截到 128。
- R 缺失补 `T:sequence`。sequence 省略或超过 int32 上限时取数组下标，其他值经非负取整。单个 Turn 内重复则裁短前缀，追加 `:index`，仍冲突再加 `:index:2`、`:index:3` 等。增量续段改变下标时结果可能不同。脉冲普遍用 Map 覆盖，没有这套后缀。不同 Turn 内相同 S、R 也不在该集合的检查范围内。
- `apps/api/app/services/telemetry_ingest_service.ts:82-127,157,207,251-260` 将 Turn 的 `occurredAt` 设为 `endedAt`，请求用 `startedAt + durationMs`，无开始时间则用 Turn 的 `endedAt`。无效时长按 0 处理。现有服务端还会为缺 R 补 `T:sequence`，过长时截前缀加 `:h:` 和 16 位摘要，同一 Turn 重复则拒绝。V2 接线需移除此补齐。以下时间均按这套现有公式解释。

## 各适配器

### Claude Code

- `claude-code/adapter.ts:298-364,456-498,522-543` 的 Hook 取 `session_id`，历史取主 JSONL 文件名去扩展名。子代理沿用主 S，前缀改为 `S:agent:agentId`。P 由主 Turn 的工具结果关联 agentId，目标子代理 Hook 还会回退到最近的主 T。K 使用缓存或日志 cwd，缺失时可取主会话或 Hook cwd。
- `transcript-parser.ts:173-192,298-329,353-380,448-479,495-505` 的 T 为 `前缀:锚点UUID`，锚点取用户或隐式首条助手记录，缺 UUID 用 `line:锚点行`。续段追加 `:cont:首个新请求行`。按消息 ID 合并流式快照。R 为 `S:message.id`，缺失则 `前缀:line:首行`。Turn 取段结束、末请求末时间、最后非助手时间的最大值，全部缺失取当前时间。请求从 API 开始、可估算的前一时间或首条时间起算，到末次快照。
- `adapter.ts:575-713` 的脉冲用 `S:message.id`，再退到 `S:uuid` 或 `游标键:offset:起始字节:增量下标`。时间取条目 timestamp 或 Hook 时钟，K 从解析出的 cwd 获取。缺消息 ID 时两条路径无法对齐。

### Codex

- `codex/adapter.ts:325-379,441-489,529-585,612-625` 和 `rollout-parser.ts:441-445,827-868` 以 session_meta 的 id 或 session_id 为准。Hook 回退子代理 agent_id、session_id 或文件名，历史回退推断文件名，解析器最终可用 `unknown-codex-session`。脉冲还依赖显式会话、游标缓存或文件名，遇到元数据可覆盖，压缩日志不发脉冲。
- `rollout-parser.ts:511-518,551-597,602-624,646-658,724-795` 的 T 为 `S:turn_id`，可沿用活动 Turn 或 `line:行号`，续段追加 `:cont:首个新行`。P 优先子代理 Hook 的 `父S:payload.turn_id`，否则用不同的 `S:root_turn_id`。K 从段或元数据 workspace roots、cwd、Hook 回退 cwd 解析。R 为 `S:response_id`，同段重复显式 ID 跳过。无 ID 或无显式记录时的 token_count 用 `基础T:line:行号`。Turn 取完成或中止事件时间、completed_at、末观测、开始时间，最后回退当前时间。请求以可估算的前一边界加间隔或本条时间定位，缺时间跟随 Turn。
- `adapter.ts:595-605,665-745` 的脉冲为 `S:response_id` 或 `S:offset:起始字节:增量下标`。token_count 用 `S:tc:累计用量指纹`，无指纹用偏移。两边都会跳过连续相同的累计指纹，只有历史能一次看到文件后方的显式记录。时间用条目 timestamp 或 Hook 时钟，K 用 resolvedCwd。

### Antigravity

- `antigravity/adapter.ts:367-413,444-527,586-588,647-665` 的 S 为 Hook conversationId 或历史目录名。两路 R 均为 `S:step:step_index`，脉冲取 created_at 或 Hook 时钟。K 在 Hook 用 workspacePaths、cwd，完结还可回退摘要 workspacePaths，历史只用摘要。
- `transcript-parser.ts:133-165,215-220,283-318,371-408` 的 T 为 `S:t:锚点step_index`，续段追加 `:c:首个新planner索引`。续段 P 是基础 T，普通 P 直接取摘要 parentConversationId，**该值是会话引用，尚未解析到父 Turn**。Turn 用各步 SQLite 完成时间、首 Token 时间或开始时间的最大值，缺失退到开始或当前时间。请求从 SQLite 开始时间或 created_at 起算，耗时取实测并考虑工具派发，或估算到下一步。末步缺完成信息时 Hook 的 `latestEndedAtIso = ctx.now` 可同时影响 Turn 和请求，历史没有该参数。

### DeepSeek

- `deepseek/index.ts:47,76-114` 只有历史读取，按游标和 T 去重。`session.ts:14,220-244,260-265,303-339` 的 S 为 `dsh-` 加 header.id 的 SHA-256 前 32 位 hex。T 为 `S-起始事件seq-0`，独立压缩取 summary 的 seq。R 为 `dsh-` 加 `JSON.stringify([header.id, e.seq])` 的同长度摘要。未传 P、K。
- `session.ts:101-151,230-244,303,339` 校验源时间，Turn 用 turn/end 或独立压缩结算事件时间。请求用流片段和增量时间计算起止，缺少流证据用事件时间及零耗时，压缩用开始到 summary 的跨度。游标 updatedAt 不参与落库。

### OpenClaw

- 原生事件见 `openclaw/plugin-runtime.ts:94-158`、`collector.ts:163-246,298-311,348,425-461,958-1044`。S 来自事件或上下文（包括 completedTurn），`privacy.ts:113-157` 保留合法不敏感 ID，其他用 `oc-sid:` 加 24 位 SHA-256 hex。缺失时用 `oc-sk:` 加 sessionKey 摘要，再退到 `oc-unknown-session`。T 依次用 `S:entry:completedTurn.entryId`、`S:run:runId`、`S:turn:本次开始毫秒`。P 用请求方 sessionKey 摘要查内存中的 Turn 提示。K 取 workspaceDir 经公共解析。
- `privacy.ts:402-409`、`collector.ts:505-530,560-604,624-631,749-755,799-818,846-888` 的普通 R 用 `S:消息ID`（外层或内层 id），缺失用 `T:sequence`。失败用 `T:err:callId`，汇总用末助手 ID 或 `T:summary`。脉冲从已构造请求复制非空 R，过滤后 `T:rt:idx` 兜底通常不可达，统一取 Turn 结束时间。Turn 取运行开始和回调时钟的较大值，子代理结束还可用事件 endedAt。请求优先现场调用开始及耗时，缺失时按消息时间倒推或随 Turn。
- 手动 Hook 和历史均读 SQLite 或 JSONL，见 `adapter.ts:332-379,463-509,533-581`、`db-reader.ts:212-237,383-427`、`session-parser.ts:133-166,272-277,336-395`。S 来自数据库 session_id 或文件头 id（回退文件名），走同一清洗。T 用 `S:entry:末消息条目ID`，再找末助手条目，缺失改用 `S:seq:组末序号`。无 P，K 来自存储的 workspaceDir。R 用 `S:助手条目ID` 或 `T:助手下标`。请求按消息或节点时间减有效耗时推回开始，Turn 取末时间、会话结束或当前时间。现场消息 ID 与外层条目 ID、汇总和失败请求都没有普遍的一一对应关系。

### OpenCode

- `opencode/plugin-config.ts:295-351,419-430` 中插件从 info 或事件取会话和消息 ID，缺任一个跳过。脉冲 R 为缩短后的 `S:msgId`，同 R 相同总量跳过。K 取运行目录末段。时间按 completed、created、当前时钟选取。
- `adapter.ts:256-288,346-397`、`db-reader.ts:177-190,306-319`、`session-parser.ts:86-119,220-259,278-321` 中完结 Hook 和历史读同一 SQLite。S 为 session.id，T 为 `S:用户或隐式助手消息ID`，续段追加 `:cont:首个新seq`，无 P。R 为 `S:消息行ID`，K 从 session.directory 走公共解析。Turn 从 idle 或开始时间起取消息及工具观测的最晚值，缺时间取当前时间。请求从 created 起算，结束取完成或更早的工具派发，未测得间隔为零。工具派发早于完成时，脉冲与持久化时间不同。

### Pi

- `pi/extension.ts:122-151,262-284,305-313` 取 sessionManager ID、文件名去时间前缀或 `pi-session`。脉冲 R 用 S 加 responseId、事件 id、消息 id、消息 timestamp 或当前毫秒，随后缩短。K 为 cwd 末段。时间取消息 timestamp 或当前时钟。
- `adapter.ts:205-251,301-344`、`session-parser.ts:190-197,237-252,271-275,290-339,409-428,470-536` 取日志头 ID、Hook 回退 ID 或文件名，解析器最终回退 `unknown-pi-session`。T 为 `S:锚点条目ID`，缺失用 `line:锚点行`，续段追加 `:cont:首个新行`。无 P，parentSession 用于排除复制的祖先。K 从日志或回退 cwd 解析。R 用 S 加 responseId、条目 id 或 `line:行号` 并缩短，压缩条目没有 responseId。Turn 取末请求结束与末工具时间较晚者，再退到开始或当前时钟。请求优先消息 timestamp，其次条目时间减耗时或条目时间，时长用原生值或到条目时间的间隔。压缩用条目时间及零耗时。

## 编排、队列和传输

| 入口与代码 | ID 和项目 | 时间与重放 |
|---|---|---|
| `cli/sync-runner.ts:220-235,438-446,530-551` 历史同步 | streamTurns 或 collectTurns 提供五个字段。投递键用于确认，随后走 Reporter | 不重算事件时间。重扫按适配器产生新载荷 |
| `cli/hook.ts:41-89`、`core/relay-client.ts:102-119,175` | 适配器 handleHook 提供字段，脉冲交给 Relay，完结进入 Reporter | 注入 `now: new Date()`，上文标明哪些路径用到它。调度本身不改时间 |
| `core/reporter.ts:228-255,297-304,465-510`、`spool.ts:147-149,179-205`、`dead-letter.ts:342` | 入队、发送前和死信恢复经过公共清洗。按 Harness、S、T 识别队列项 | 无效 endedAt 在清洗时用当前时间，非法开始时间被丢弃。正常重试复用已清洗时间。旧 500 条队列项若被更长的同前缀重扫替换，时间随新载荷 |
| `core/relay-server.ts:484-519,589-603,795-827` | 脉冲按 Harness、K 分组，K 截到 128，对 R trim 再缩短，缺 R 丢弃，同 R 最后一次覆盖。完结触发队列 flush | 有限数字或非空字符串原样传递（字符串去空白），缺失省略 |
| `core/ws-ingest-client.ts:147-172,193-239,304-326`、`client.ts:127-183` | WS、HTTP 批量、单条、回退传已有请求或 Turn，不生成五个字段 | 发送及拆批不重算时间。完结使用公共落库公式 |
| `apps/api/app/telemetry/realtime/memory_realtime_store.ts:82-118,147-170,542-574` | 用设备和 R 作内存键，完结记录也按该键同步 | 缺失或空时间用接收时钟，过远未来钳到当前时刻，过旧或非法丢弃。仅影响内存 |

## 缩短与哈希位置

| 位置 | 现有行为 |
|---|---|
| `core/normalizer.ts:130-159,238-279,346-366,429-461`、`relay-server.ts:499-502,797-800` | 公共项目截断、ID 缩短、重复后缀及实时二次处理 |
| `opencode/plugin-config.ts:141-158,306,331`、`pi/extension.ts:135-151,264-266` | 内嵌两份 SHA-256 缩短及 basename 截 128 实现，缺公共 NUL 分支。Pi 的 `session-parser.ts:505-508` 还提前调用公共缩短 |
| `openclaw/privacy.ts:113-157`、`collector.ts:528-530,560,591,799-802,875,958-965`、`session-parser.ts:275-277,348-350` | 会话及 sessionKey 独立摘要，多个分支提前调用公共缩短 |
| `deepseek/session.ts:14,220,324` | 会话和请求预先无密钥摘要。接线时须在这之前确定逻辑输入 |
| `apps/api/app/services/telemetry_ingest_service.ts:251-260` | 服务端缺 R 时另有一套哈希缩短 |
| `opencode/plugin-config.ts:96`、`pi/extension.ts:73`、`openclaw/adapter.ts:622`、`core/spool.ts:452-468` | 分别用于 IPC 路径、来源游标或队列文件名，不作为上报身份。Claude Code、Codex、Antigravity 未发现独立的身份缩短副本 |

## 后续接线待定事项

1. 在拼接前保留原始 S，统一缺失 R 和同会话重复 R 的补齐。设计稿的 NUL 分隔无法区分含内嵌 NUL 的两组输入。本阶段函数对含 NUL、孤立代理码元或空 ID 返回 `invalid_id`，避免拼接歧义和 UTF-8 替换。可选缺失字段由调用方保持空值。
2. 先确定每个来源能复现的结束时间及无可靠时间时的处理，再启用带 `occurred_at` 的物理唯一键。重发同一批次能保持时间，无法修复另一入口重新构造时的漂移。
3. 统一项目发现、父引用和上游的本地稳定 ID。部分模式只从已识别的项目键生成片段。目录名、Git 来源和上游身份仍由后续接线提供。
