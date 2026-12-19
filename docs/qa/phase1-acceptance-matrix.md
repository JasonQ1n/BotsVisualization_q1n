# BotsVisualization Phase 1 验收矩阵、Phase 0 风险核查与契约对齐评估

- **基线分支与提交**：`upstream/main` @ `07f5d59`（`07f5d595e355def47a4c81757e483ddafa2fe2124638e1e41ae3f5bbcc5c9c18`）
- **所属领地**：质量门禁与评审（`@JasonQ1n`，`docs/qa/`、`tests/unit/`、`scripts/test-ui-smoke.mjs`）
- **覆盖阶段**：Phase 1 Wave 0（基线审计与契约门禁）、Wave 1（Worker 数据核心层 & UI 视图交互层）、Wave 2（冒烟/回归测试与独立盲审收口）

---

## 0. 核心结论速览（Executive Summary）

1. **基线门禁实跑结果：`PASS`**
   - 基于 `07f5d59` 实跑 `npm run typecheck`、`npm test`（23/23 通过）、`npm run build`、`orca plugin validate .` 及合成冒烟 `npm run test:ui`（10/10 浏览器检查通过），退出码均为 `0`。
2. **Phase 0 基线风险审计结果：识别 11 项代码级具体风险（无阻断基线构建项，含多项 Wave 1 必改高优项）**
   - **`agent.status.changed` 载荷处理**：无 `sessionId` 时动态哈希 `source_key` 导致 `waiting`/`working` 幽灵状态无法清除；`workspaceId` 直接当成仓库级 `project_id` 造成拓扑项目分裂；未提取必选 `paneKey` 与 `mainAgent.outcome`；单席位 `done` 会把全局轮询活跃度重置为 `unknown`；`orca_host` 未写入 `health` Map 且缺少单元测试。
   - **ACP 会话与 AGY 路径白名单执行**：`session_domain` 硬编码单文件路径且固定单根目录 `orcaRoot`，阻断外部或独立子目录的 ACP 会话库；AGY 仅枚举 4 个席位且硬编码 `~/.agent-homes/<seat>`；`DENY` 正则无词边界易误伤含 `token`/`auth` 子串的合法会话文件名，而放宽可配置根目录时若缺少每席位子目录隔离则存在跨席位串读风险。
   - **时间轴缺口带（Timeline Gap Bands）表达**：UI `.gap-band` 仅为 `flex-wrap` 等宽胶囊按钮，忽略 `payload_redacted.from`/`to` 区间时长且未与回放滑轨做水平比例对齐；时间域 `[start, end]` 未纳入裁剪前窗口 `gap.from` 导致历史裁剪缺口越界；回放游标滑入缺口内部（`from <= replayAt < observed_at`）时 `projection.ts` 会过滤掉该缺口事件导致检查器证据丢失；合成样本 `e8` 与开放态容量缺口存在载荷结构差异。
3. **Wave 1 启动前是否需要主仓契约 / 根配置独立 PR：`YES`**
   - **`src/protocol.ts`：`YES`（跨 Worker ↔ UI IPC 的分页事件读取 `cursor` / `afterSeq` 必需前置契约小 PR；建议同 PR 同步冻结 `GapPayload` 与可选 `open_gaps` 类型）**。
   - **`.github/` CI 配置：`YES`（若主仓按 `docs/collaboration.md` §4.5/§6 启用自动 PR CI 门禁，需由 `@JasonQWJ` 先补充 `.github/workflows/` 工作流小 PR；不阻塞纯本地编译）**。
   - **`orca-plugin.json`：`NO`**（保持零新增 Hook 与现有只读能力声明，可配置根目录走插件私有目录 `privateDir` JSON 配置即可）。
   - **`package.json` / 锁文件 / 构建配置：`NO`**（现有 Node `>=22.13` 原生 `node:sqlite`、React 19、`@xyflow/react`、Zustand、Playwright 已完整覆盖）。

---

## 1. Phase 0 基线风险核查清单（基于 `07f5d59` 源码审计）

### 1.1 `agent.status.changed` 载荷处理审计

审计对象：`orca-plugin.json`、`src/worker/index.ts`（`safeText`、`recordHostEvent`、`tick`、`activate`）、`src/worker/domain/projection.ts`（`status`、`project`）、`src/worker/scheduler.ts`（`Scheduler.interval`）。

| 风险 ID | 级别 | 精确文件与符号定位（`07f5d59`） | 代码现状与缺陷机理 | Wave 1 / Wave 2 收口要求 |
| --- | --- | --- | --- | --- |
| `R-P0-01` | High | `src/worker/index.ts:38-40`（`recordHostEvent`）<br>`src/worker/domain/projection.ts:53-56`（`project`） | `recordHostEvent` 将 `id = sha256([workspace, session, terminal, state, time])` 同时赋给 `event_id` 与 `source_key`。在 Orca Host API `PluginEvents['agent.status.changed']` 中 `sessionId?: string` 为可选字段；当事件不含 `sessionId`（或被 `safeText` 置为 `null`）但后续通过绑定解析或同源关联归入席位时，`projection.ts` 中 `item = ent.item_id ?? ent.session_id ?? e.source_key` 会因每次状态切换的 `state` 与 `time` 不同而生成全新 `item` 键，导致先前的 `waiting`（驻留 `a.needs`）或 `working`（驻留 `a.states`）永远无法被同一终端后续的 `done` 事件覆盖清除。 | `source_key` 应基于稳定实体键（优先 `sessionId`，否则 `paneKey` / `terminalId`）构造，而将 `receivedAt` 与 `state` 仅用于 `event_id` 去重哈希；单测需覆盖“无 `sessionId` 面板 `waiting -> done` 状态清除”。 |
| `R-P0-02` | High | `src/worker/index.ts:38,40`（`recordHostEvent`）<br>`src/worker/domain/projection.ts:69-72`（`project`） | 宿主载荷中的 `workspaceId: string \| null` 代表 worktree / 文件夹工作区实例（无法绑定工作区时为 `null`，且宿主另有 `workspaceListId`），但 `recordHostEvent` 直接将其写入 `entity_json.project_id`。这会导致 `projection.ts` 生成 `project:<workspaceId>` 节点，与 `orchestration` / `session_domain` 产出的仓库级 `project_id` 无法对齐，造成同一项目下多个 worktree 被拆成孤立项目节点。 | 区分工作区标识与仓库级 `project_id`（未确证归属项目前不把 `workspaceId` 冒充为确定 `project_id`，或仅在已验证映射关系下关联），并在 `payload_redacted` 中安全保留已清洗的 `workspace_id` / `workspace_list_id`。 |
| `R-P0-03` | Medium | `src/worker/index.ts:37-41`（`recordHostEvent`） | 未读取宿主事件必选字段 `paneKey: string` 及可选结构 `mainAgent?: { state, outcome, stateStartedAt }`：<br>1. 同一工作区两个无 `sessionId`/`terminalId` 面板在同一毫秒上报相同 `state` 时，`sha256([workspace, null, null, state, time])` 会发生 `event_id` 碰撞并被 `ON CONFLICT(event_id) DO NOTHING` 静默丢弃；<br>2. 丢弃了 `mainAgent.outcome`（`success` / `failure` / `cancellation` / `superseded` / `interruption` / `unconfirmed`）与 `stateStartedAt`，无法区分正常完成与异常中断的 `done`。 | 将 `safeText(p.paneKey)` 纳入幂等哈希与受限载荷字段；对枚举白名单内的 `mainAgent.outcome` 与合法数值 `stateStartedAt` 做只读采集，未知值静默忽略。 |
| `R-P0-04` | Medium | `src/worker/index.ts:41,71`（`recordHostEvent`、`tick`）<br>`src/worker/scheduler.ts:6-9`（`Scheduler.interval`）<br>`src/ui/editor/App.tsx:99` | 1. `activity = state === 'working' ? 'active' : 'unknown'` 为模块级单值覆盖：当席位 A 仍在 `working` 而席位 B 上报 `done` 时，全局 `activity` 被改写为 `'unknown'`，采样间隔立即从 `2,000 ms` 退化至 `10,000 ms`；同时代码没有任何分支将 `activity` 设为 `'inactive'`，`30,000 ms` 空闲降频档在运行期不可达。<br>2. `tick()` 仅遍历 6 个轮询源，`orca_host` 从未写入 `health` Map，导致 UI 检查器对 `orca_host` 事件查询 `view.sources` 恒为 `undefined`，无法显示新鲜度状态。 | 按活跃面板/会话集合维护 `activity`（任一已知面板处于 `working` 则保持 `active`）；为 `orca_host` 注册被动事件源健康项（区分“等待宿主事件”与轮询过期 `stale`）。 |
| `R-P0-05` | Medium | `src/worker/index.ts:36-42,84`<br>`tests/unit/*.test.ts` | 现有 23 条单元测试未覆盖 `recordHostEvent` 或 `activate` 的宿主事件监听分支，对缺省字段、非法字符截断（`safeText` 160 字符限制）、幂等去重与状态流转缺少回归保护。 | 将 `recordHostEvent` 抽为可单测纯函数/注入式辅助函数，并在 Wave 2 `tests/unit/` 中补齐正反例回归测试。 |

---

### 1.2 ACP 会话路径白名单与多源目录边界审计

审计对象：`src/worker/index.ts`（`privateDir`、`orcaRoot`、`readConfig`、`scanOne`）、`src/worker/security/allowlist-and-redact.ts`（`DENY`、`safeReadPath`）、`src/worker/adapters/schema-probe.ts`（`openReadOnly`）、`src/worker/adapters/session-domain-db.ts`、`src/worker/adapters/agy-sqlite.ts`。

| 风险 ID | 级别 | 精确文件与符号定位（`07f5d59`） | 代码现状与缺陷机理 | Wave 1 / Wave 2 收口要求 |
| --- | --- | --- | --- | --- |
| `R-P0-06` | High | `src/worker/index.ts:27-29,54-55`（`orcaRoot`、`scanOne`）<br>`src/worker/adapters/session-domain-db.ts:4-6` | `scanOne` 对 `name === 'session_domain'` 硬编码 `file = join(orcaRoot, 'agent-session-domain.db')` 且固定 `roots = [orcaRoot]`，完全忽略 `session_domain-profile.json` 中的自定义路径；且 Linux 下硬编码 `~/.config/orca` 未遵循 `$XDG_CONFIG_HOME` / `$XDG_DATA_HOME`。若 ACP 模式会话库位于其他受批准目录或采用不同数据库文件名，采集器无法接入。 | 在不突破默认 fail-closed 前提下，仅允许经显式 profile 声明且通过严格根目录白名单校验的会话库路径；未配置或越界路径一律拒绝并保持状态可诊断。 |
| `R-P0-07` | High | `src/worker/index.ts:43,54-55,61`（`SourceName`、`scanOne`）<br>`src/protocol.ts:1`（`SEATS`） | 1. `SourceName` 仅包含 `'agy-worker-a' \| 'agy-worker-b' \| 'agy-qa' \| 'agy-scout'`，缺失 `SEATS` 中的 `'assistant'` 与 `'coordinator'`。<br>2. AGY 允许根目录硬编码为 `[join(homedir(), '.agent-homes', name.slice(4))]`。当实际部署使用用户自定义隔离根目录时，`safeReadPath` 直接抛出 `'路径不在白名单'`，触发 `scanOne` 降级与 `Scheduler.failure` 退避熔断。 | Wave 1 支持在本地受控配置中声明可配置 AGY 根目录（默认仍回退至 `~/.agent-homes/<seat>`），并对齐 `SEATS` 枚举与每席位独立子目录约束。 |
| `R-P0-08` | Medium | `src/worker/security/allowlist-and-redact.ts:5,8-14`（`DENY`、`safeReadPath`）<br>`src/worker/adapters/schema-probe.ts:6`（`openReadOnly`） | 1. **误杀风险**：`DENY` 正则后半段 `(?:oauth\|auth(?:entication\|orization)?\|credentials?\|cookie\|secret\|token\|\.keychain\|\.pem\|\.p12)/i` 无路径分隔符或词边界约束，若合法 ACP/AGY 用量或会话库路径含 `token`（如 `token-stats.db`）或 `auth`（如 `authoring`），会被直接拦截。<br>2. **放宽根目录后的跨席位串读风险**：若 Wave 1 允许自定义根目录但未强制“席位专属子目录隔离 + 允许文件后缀（如 `.db`/`.sqlite`/`routes.conf`）”，配置错误时可能将席位 A 的库配置给席位 B，污染 `entity_json.agy_seat` 精确绑定；此外 `openReadOnly` 打开 WAL 数据库前未额外校验 `<db>-wal` / `<db>-shm` 伴生文件是否为符号链接。 | 收紧 `DENY` 词边界以精确拦截凭据/密钥目录与认证文件且不误伤合法统计文件名；可配置根目录必须强制校验 `realpath` 位于对应 `<seat>` 专属子目录内、文件后缀合规，并校验 `-wal`/`-shm` 非外部符号链接。 |
| `R-P0-09` | Medium | `tests/unit/store-and-scheduler.test.ts:10` | `safeReadPath` 目前仅有 1 条 `oauth-credential.log` 单测断言，未覆盖符号链接跳出白名单根目录、同前缀兄弟目录绕过（`<root>/qa` vs `<root>/qa-2`）、传入目录而非普通文件、根目录不存在等关键安全边界。 | Wave 2 在 `tests/unit/` 中建立完整的 `safeReadPath` 与可配置根目录隔离矩阵测试。 |

---

### 1.3 时间轴缺口带（Timeline Gap Bands）表达与回放一致性审计

审计对象：`src/ui/editor/App.tsx`、`src/ui/style.css`、`src/worker/domain/projection.ts`、`src/worker/store/event-store.ts`、`src/worker/index.ts`、`tests/fixtures/synthetic.ts`。

| 风险 ID | 级别 | 精确文件与符号定位（`07f5d59`） | 代码现状与缺陷机理 | Wave 1 / Wave 2 收口要求 |
| --- | --- | --- | --- | --- |
| `R-P0-10` | High | `src/ui/editor/App.tsx:69,108`<br>`src/ui/style.css:2`（`.gap-band`） | `.gap-band` 采用 `display: flex; flex-wrap: wrap` 渲染离散胶囊按钮 `<button className="gap">缺口 · {e.observed_at.slice(11,19)}</button>`：<br>1. 完全未读取缺口事件的 `payload_redacted.from` 与 `payload_redacted.to`；<br>2. 按钮宽度仅由文字决定，数秒抖动与数小时采集停机视觉宽度相同，且与上方 `<input type="range">` 回放时间轴滑轨不存在水平比例对应关系；<br>3. 对 `retention_trim` 缺口而言，`e.observed_at` 是执行裁剪的当前时刻而非被删历史区间 `[from, to]`，按钮文案显示的时间点本身即偏离真实缺口位置。 | Wave 1 将 `.gap-band` 升级为与回放时间轴同时间域对齐的按比例区间轨道（`left%` / `width%` 由 `[from, to]` 相对时间轴总跨度计算），同时保留最小可点击像素宽度、无障碍标签与起止时长提示。 |
| `R-P0-11` | High | `src/ui/editor/App.tsx:22-24,35-40,61,108`<br>`src/worker/domain/projection.ts:38`<br>`src/worker/store/event-store.ts:50-51,87-89`<br>`tests/fixtures/synthetic.ts:12` | 1. **时间域裁剪越界**：`App.tsx:23-24` 仅用 `ordered[0].observed_at` 与 `ordered[last].observed_at` 定义 `[start, end]`。当 `EventStore.prune()` 删除最早批次 `[t0, t249]` 并在 `t_now` 写入 `retention_trim` 缺口时，`from = t0 < ordered[0].observed_at`（同理 `collector_unobserved` 也可能早于窗口首条事件）；若不将有效 `gap.from` / `gap.to` 纳入时间轴总域计算，比例定位会出现负数越界或错误挤在最右端。<br>2. **回放区间内缺口证据丢失**：`projection.ts:38` 过滤条件为 `e.observed_at <= at`。由于 `collector_unobserved` 与 `capacity_pause` 的 `observed_at` 均为缺口结束时刻 `to`（`retention_trim` 更晚），当回放时间 `replayAt` 落在 `[from, to)` 区间内部时，`view.events` 会把该 `gap` 事件过滤掉，导致检查器 `found` 为空且界面无“当前回放处于采集缺口内”的警示。<br>3. **缺口载荷异构与开放缺口不可见**：Worker 三类缺口均写入 `{ from, to, reason }`，但 `tests/fixtures/synthetic.ts:12` 的 `e8` 仅含 `{ reason: 'collector_stopped' }`（无 `from`/`to`）；此外容量暂停期间 `.open-gap.json` 在恢复写入前不会生成 `Snapshot.events` 记录。 | 1. 时间轴起止域需合并有效 `gap.from` / `gap.to`，并对 `end === start` 做除零保护；<br>2. 兼容无 `from`/`to` 的退化单点缺口（退化为 `observed_at` 处的最小宽度标记，确保现有合成 fixture 不崩溃）；<br>3. 检查器与回放视图在 `from <= replayAt <= to` 时保留缺口证据展示并给出明确缺口期警示。 |

---

## 2. Wave 1 契约与根配置对齐评估（Contract-Alignment Check）

### 2.1 总体裁决：**`YES`（需要前置主仓契约小 PR）**

依据 [docs/collaboration.md](../collaboration.md) 第 2 节“角色与模块领地”及第 3.1 节“契约先行”规则，对照 `07f5d59` 逐文件核查结论如下：

| 公共契约 / 根配置文件 | 是否需要前置 PR | 归属角色 | 详细依据与边界说明 |
| --- | --- | --- | --- |
| `src/protocol.ts` | **`YES`（必需）** | `@JasonQWJ` | `07f5d59` 中 `SnapshotRequest`（第 17 行）仅定义为 `{ project_id?: string }`，`Snapshot`（第 16 行）无分页游标/`has_more` 元数据，`IpcRequests`（第 20 行）仅包含 `'snapshot.get'`、`'ui.heartbeat'`、`'cockpit.open'`。Wave 1 的**分页事件读取（`cursor` / `afterSeq`）**一旦跨越 Worker ↔ UI IPC 边界，Worker（`src/worker/`）与 UI（`src/ui/`）均不得私自约定未写入 `src/protocol.ts` 的请求参数或返回结构，必须先合入独立契约小 PR。建议同一小 PR 一并补充可选 `GapPayload` 与 `open_gaps` 类型定义。 |
| `.github/`（CI 工作流） | **`YES`（若启用自动 CI 门禁则必需）** | `@JasonQWJ` | `07f5d59` 的 `.github/` 目录仅含 `CODEOWNERS` 与 `pull_request_template.md`，**尚不存在 `.github/workflows/*.yml`**。虽不阻塞本地 `npm test` / `npm run build`，但若主仓按 `docs/collaboration.md` §4.5 与 §6 要求 PR 自动跑通 GitHub Actions 检查，则需由 `@JasonQWJ` 单独合入 Node `>=22.13` CI 配置小 PR。 |
| `orca-plugin.json` | **`NO`** | `@JasonQWJ` | 当前已声明 `"execution": "trusted-worker"`、`"engines": { "orca": ">=1.4.314" }`、只读能力 `agent:read` + `workspace:read` 及事件 `agent.status.changed`。Wave 1 五项任务均不新增 Hook 或写权限；只要可配置 AGY 根目录沿用插件私有目录 `privateDir` 下的 profile JSON（而非接入宿主 `settings:own`），`orca-plugin.json` 无需任何修改。 |
| `package.json` / `package-lock.json` | **`NO`** | `@JasonQWJ` | Node `>=22.13` 内置 `node:sqlite` 与 `node:test`，前端已锁定 React 19、`@xyflow/react` 12、Zustand 5，构建与冒烟已锁定 Vite 7、esbuild、tsx、Playwright。Wave 1 与 Wave 2 无需新增任何依赖包。 |
| `tsconfig.json` / `vite.config.ts` | **`NO`** | `@JasonQWJ` | 现有 TypeScript 严格模式与 Vite 双产物隔离构建（`dist/` 排除测试 fixture、`dist-mock/` 供本地冒烟）满足 Wave 1 需求，无需前置修改。 |

---

### 2.2 Wave 1 五项任务的契约依赖拆解与并行顺序

| Wave 1 任务 | 负责领地 | 是否阻塞于 `src/protocol.ts` PR | 对齐细节与建议契约增量 |
| --- | --- | --- | --- |
| 1. 通配 `routes-conf.ts` | `src/worker/adapters/routes-conf.ts`（`@xjasonqin-svg`） | **否（可立即开工）** | `RouteHint` 定义于 `routes-conf.ts` 内部，`SEATS` 六席位常量已在 `src/protocol.ts:1` 冻结；保持非敏感子集解析与凭据拒绝策略即可，无需改动共享协议。 |
| 2. 可配置 AGY 根目录 | `src/worker/index.ts`、`src/worker/adapters/agy-sqlite.ts`、`src/worker/security/allowlist-and-redact.ts`（`@xjasonqin-svg`） | **否（可立即开工）** | 在 `privateDir` 的 `agy-<seat>-profile.json`（`AgyProfile` / `readConfig`）中扩展受白名单校验的根目录字段并补齐 `SEATS` 支持，属于 `src/worker/` 内部配置结构，无需改动 `src/protocol.ts` 或 `orca-plugin.json`。 |
| 3. 分页事件读取 `cursor` / `afterSeq` | `src/worker/`（`@xjasonqin-svg`）+ `src/ui/`（`@weijieqin2-lab`） | **是（IPC 联调前须先合入 `src/protocol.ts` PR）** | `EventStore` 内部基于 `seq` 的分页查询可先在 `src/worker/store/event-store.ts` 编写，但跨进程 IPC 需先在 `src/protocol.ts` 冻结向后兼容协议：<br>• 扩展 `SnapshotRequest`（或新增 `IpcRequests['events.page']`）：支持可选 `afterSeq?: number`、`cursor?: string`、`limit?: number`、`project_id?: string`；<br>• 扩展返回结构：包含 `events: EventRow[]`、`next_cursor?: string \| null`（或 `last_seq?: number \| null`）、`has_more?: boolean`、`reset_required?: boolean`（当 `afterSeq` 已被 `retention_trim` 裁剪时显式通知客户端重拉基线并展示缺口）。 |
| 4. UI 按比例时间轴缺口带 | `src/ui/editor/App.tsx`、`src/ui/style.css`（`@weijieqin2-lab`） | **软依赖（基于现有 `payload_redacted` 可先行开发，推荐随契约 PR 冻结 `GapPayload`）** | 现有 `EventRow.payload_redacted`（`Record<string, JsonValue>`）已承载 `{ from, to, reason, first_seq, last_seq }`，UI 可直接做运行时守卫解析并对无 `from`/`to` 的旧样本降级显示；建议在 `src/protocol.ts` 契约小 PR 中同步导出 `GapPayload` 类型（及可选 `Snapshot.open_gaps`），并在后续由 `@newjasonqin-sketch` 独立更新 `tests/fixtures/synthetic.ts` 补充带 `from`/`to` 的区间缺口样本。 |
| 5. UI 检查器完整证据链 | `src/ui/editor/App.tsx`、`src/ui/style.css`（`@weijieqin2-lab`） | **否（现有 `Snapshot` 字段已完备）** | `Snapshot` 已包含 `events`、`links`、`unlinked`、`nodes`、`edges`、`sources` 全量字段。UI 可直接沿“选中实体 → `entity_json` / `edge.evidence_ref` → `LinkRow` 多跳绑定链（`valid_from` / `valid_to` / `confidence`）→ 关联 `EventRow`（`seq` / `event_id` / `source_instance` / `source_version`）”完整渲染证据链，无需强制改动 `src/protocol.ts`。 |

> **建议的最小前置契约 PR 范围（供 `@JasonQWJ` 拍板）**：单独立项小 PR 仅修改 `src/protocol.ts`（向后兼容新增分页请求/响应类型与 `GapPayload` 辅助接口），合入 `main` 后各 Fork 执行 `git fetch upstream` 再合入跨层分页代码，实现零冲突并行。

---

## 3. Phase 1 全周期验收矩阵（Acceptance Matrix）

> **盲审门禁总则**：自动化构建与单测全绿仅为底线。独立评审将逐项核对实际 `git diff`、实跑验证输出与最终交互交付物；凡核心能力私自缩水（如缺口带仍为等宽按钮、检查器未打通多跳绑定证据链、分页存在静默漏读或突破 512 KiB 限制崩溃、路径白名单可被符号链接或跨席位配置绕过），一律按 **`P0` 判 `FAIL`**，严禁降级放行。同一任务最多打回 **2 轮**，第 2 轮仍未闭环则汇总剩余风险与备选方案升级交由主仓维护者裁决。

### 3.1 Wave 0：QA 基线审计与契约门禁（`@JasonQ1n` / `@JasonQWJ`）

| 用例 ID | 验收项 | 验收标准（Pass Criteria） | 验证命令 / 检查方式 |
| --- | --- | --- | --- |
| `G-W0-01` | 分支基线与领地边界合规 | 特性分支严格从 `upstream/main`（`07f5d59`）切出，Fork `main` 零直接业务提交；改动 100% 限定在 `docs/qa/`（及必要时的 QA 领地文件），未触碰 `src/`、`orca-plugin.json`、`package.json` 或锁文件。 | `git merge-base upstream/main HEAD`<br>`git diff --name-only upstream/main...HEAD` |
| `G-W0-02` | Phase 0 三大重点风险落盘 | `docs/qa/phase1-acceptance-matrix.md` 对 `agent.status.changed`、ACP/AGY 路径白名单、时间轴缺口带给出精确到 `07f5d59` 文件名、符号与行号的代码级风险清单与修复门禁。 | 人工盲审对照 `07f5d59` 源码逐条核验符号与行号。 |
| `G-W0-03` | Wave 1 契约前置裁决明确 | 对 `src/protocol.ts`、`orca-plugin.json`、`package.json` 及 `.github/` CI 配置给出明确的 `YES / NO` 结论与拆分顺序，无模糊表述。 | 核查本文档第 2 节契约评估表。 |
| `G-W0-04` | 基线工程验证全绿 | 类型检查、单元测试、生产构建、插件清单校验与合成 UI 冒烟全部通过且退出码为 `0`。 | `npm run typecheck && npm test && npm run build && orca plugin validate .` |
| `G-W0-05` | 安全与隐私零泄漏扫描 | 提交内容与 PR 描述中零本地绝对路径、零 `.db`/日志/密钥/Token/`.envrc`/`dist/`、零内部私有编排代号或私有目录名。 | `git status --short` + 敏感词与绝对路径正则扫描。 |

---

### 3.2 Wave 1A：数据与核心层验收门禁（Worker，领地 `src/worker/`，`@xjasonqin-svg`）

| 用例 ID | 模块 / 功能 | 核心验收标准（Pass Criteria） | 必测边界与反缩水一票否决项（P0 Fail Conditions） |
| --- | --- | --- | --- |
| `G-W1W-01` | 通配 `routes-conf.ts` 解析器 | 1. 支持经批准的通配路由规则（如 `*.route=<value>`）及 `SEATS` 全席位 `<seat>.route=<value>`、空行与 `#` 注释；<br>2. 保留 `safeReadPath` 根目录校验、文件名 `routes.conf` 约束与 64 KiB 体积上限；<br>3. 命中凭据敏感词（`SECRET` 正则）或非法格式时立即 fail-closed 抛错，且异常消息**绝不回显**原文件敏感内容；<br>4. 路由提示仅作非敏感元数据或受控辅助信息，不伪造未经证实的 `confidence: 'exact'` 席位身份绑定。 | • 报错文本泄露原行内容或 Token 片段；<br>• 通配规则绕过字符白名单接受任意注入串；<br>• 将未验证路由直接映射为 `exact` 席位归属。 |
| `G-W1W-02` | 可配置 AGY 根目录与 ACP 会话路径白名单 | 1. 支持在 `privateDir` 配置中显式指定受批准的 AGY 根目录（未指定时安全回退默认 `~/.agent-homes/<seat>`），并覆盖 `SEATS` 所需席位；<br>2. `safeReadPath` 经 `realpath` 解析后严格校验目标文件位于对应席位/来源专属目录边界内（`resolved.startsWith(root + path.sep)`），拒绝符号链接逃逸、目录对象及跨席位混读；<br>3. 优化 `DENY` 词边界，既严格拦截 Keychain / `.ssh` / `.aws` / OAuth / 凭据密钥文件，又避免对合法统计库文件名误杀；<br>4. 只读连接保持 `{ readOnly: true }` 与 `PRAGMA query_only=ON`，绝不对源库执行 checkpoint 或 `immutable=1`。 | • 符号链接可指向白名单外文件并被读取；<br>• 席位 A 配置可读取席位 B 目录数据并打上席位 A 标签；<br>• 对业务源库产生任何写操作或锁阻塞。 |
| `G-W1W-03` | 分页事件读取 `cursor` / `afterSeq` | 1. 对齐主仓合入后的 `src/protocol.ts` 分页契约，在 `EventStore` 与 Worker IPC 层提供基于单调递增 `seq` 的确定性游标分页（如 `afterSeq` / `limit` / `project_id`）；<br>2. 连续分页遍历满足**零重复、零漏读、严格保序**，单次响应严格受单页条数与 `SNAPSHOT_LIMIT_BYTES`（512 KiB）保护；<br>3. 当客户端传入的 `afterSeq` 落后于 `EventStore` 因 `retention_trim` 保留的最小 `seq` 时，显式返回重同步/缺口标记（如 `reset_required` 或随页返回 `retention_trim` 缺口事件），绝不静默伪装成连续无缺失增量。 | • 批次边界出现重复消费或漏掉 `seq`；<br>• 超大事件集下仍一次性全量序列化触发 512 KiB 崩溃而无分页降级；<br>• 裁剪跨越后静默返回空增量掩盖历史丢失。 |
| `G-W1W-04` | `agent.status.changed` 稳健采集与状态收敛 | 1. 稳定 `source_key`（无 `sessionId` 时回退 `paneKey` / `terminalId`），确保同一终端从 `waiting`/`blocked`/`working` 进入 `done` 后准确清除 `needs_you` 与活跃状态；<br>2. 将 `paneKey` 纳入 `event_id` 哈希消除同毫秒碰撞，按白名单提取 `mainAgent.outcome` 与 `stateStartedAt`；<br>3. 修复全局 `activity` 被单席位 `done` 误降频的问题，并将 `orca_host` 纳入来源健康视图。 | • 无 `sessionId` 事件在完成后仍永久残留 `waiting_human`；<br>• 任一席位仍在 `working` 时采集调度被其他席位 `done` 误降回 10s 档。 |

---

### 3.3 Wave 1B：视图与交互层验收门禁（UI，领地 `src/ui/`，`@weijieqin2-lab`）

| 用例 ID | 模块 / 功能 | 核心验收标准（Pass Criteria） | 必测边界与反缩水一票否决项（P0 Fail Conditions） |
| --- | --- | --- | --- |
| `G-W1U-01` | 按比例时间轴缺口带（Proportional Gap Bands） | 1. 缺口轨道与回放时间轴共享统一时间域 `[domainStart, domainEnd]`（合并事件 `observed_at` 与有效 `gap.from` / `gap.to`），每个区间缺口按 `left% = (from - domainStart) / span`、`width% = (to - from) / span` 渲染真实比例带宽；<br>2. 设置合理的最小可见/可点击宽度（如 `min-width`），使短时缺口与无 `from`/`to` 的退化单点缺口（如旧样本 `e8`）均清晰可点且在 `span === 0` 时无 `NaN`/`Infinity` 样式异常；<br>3. 悬停或选中缺口带可查看缺口原因（`reason`）及起止时间；当回放游标处于缺口 `[from, to]` 区间内时，界面给出明确“当前时刻处于采集缺口，状态可能不完整”提示，且检查器不丢失缺口证据。 | • 仍采用与持续时长无关的等宽静态按钮列表充当缺口带；<br>• `retention_trim` 前窗口缺口出现负偏移裁切或错位到时间轴末尾；<br>• 单事件或无 `from`/`to` 样本导致页面白屏或样式崩溃。 |
| `G-W1U-02` | 检查器完整证据链（Full Inspector Evidence Chain） | 1. 选中任意席位卡片、项目/任务/会话节点、拓扑边、未关联项、普通事件或缺口事件时，检查器完整展示四层证据链：<br>  a) **当前投影结论**（状态、置信度 `exact`/`inferred`/`unknown`、QA 轮次、用量）；<br>  b) **关联与绑定路径**（遍历 `Snapshot.links` 展示支撑该席位/边归属的全部单跳或多跳 `LinkRow`，含 `from -> to`、`relation`、`confidence`、`valid_from` / `valid_to` 及绑定证据事件 ID，点击可跳转对应证据事件）；<br>  c) **底层观测事件详情**（`event_id`、`seq`、`type`、`evidence_type`、`source` / `source_instance`、`source_key`、`source_version`、`source_time`、`observed_at`、脱敏后 `entity_json` 与 `payload_redacted`）；<br>  d) **来源健康与新鲜度区分**（明确区分“当前来源健康”与“历史回放时刻来源健康不可重建”）；<br>2. 对 `inferred` 边、`unknown` 状态与未关联事件保留显式不确定性警示，不猜测席位。 | • 点击通过 `bot -> session -> seat` 多跳绑定的节点时仍错误显示“无已记录绑定”；<br>• 隐藏 `seq` / `source_version` / `entity_json` / `valid_from` 等关键溯源字段；<br>• 将 `inferred` 或 `unknown` 渲染为确定因果事实。 |
| `G-W1U-03` | 分页事件流与主/侧双视图协同 | 1. `cockpit-store.ts` 与主区编辑器对接冻结后的分页协议，支持基于 `afterSeq` / `cursor` 的增量追赶或分页加载，避免全量重拉超限；<br>2. 右侧精简态势栏（`panel`）与主区四区指挥台（`editor`）在搜索、项目筛选、折叠、推断边开关、LIVE/历史回放切换下状态一致且零控制台报错（`pageerror === 0`）。 | • 私自绕过 `src/protocol.ts` 硬编码未冻结 IPC 方法或字段；<br>• 分页合并时事件重复渲染或乱序导致回放跳变。 |

---

### 3.4 Wave 2：集成冒烟、回归测试与盲审收口门禁（QA，领地 `tests/unit/`、`scripts/test-ui-smoke.mjs`、`docs/qa/`，`@JasonQ1n`）

| 用例 ID | 验收维度 | 核心验收标准（Pass Criteria） | 验证命令 / 准出判据 |
| --- | --- | --- | --- |
| `G-W2-01` | 单元与回归测试集扩充 | 在 `tests/unit/` 新增并通过 Wave 1 全量回归测试：<br>• `routes-conf.ts` 通配规则、注释、超长文件、凭据拦截零回显；<br>• `safeReadPath` 与可配置 AGY/ACP 根目录的符号链接逃逸、同前缀兄弟目录绕过、跨席位隔离、`DENY` 词边界正反例；<br>• `EventStore` + IPC 分页（多页连续游标、项目筛选、`retention_trim` 跨越重同步、512 KiB 边界）；<br>• `recordHostEvent` 缺失 `sessionId` 状态收敛、`paneKey` 幂等、多席位并发 `activity` 保持。 | `npm test` 退出码 `0`，新增用例全部实跑通过，严禁删减或弱化基线已有 23 条回归断言。 |
| `G-W2-02` | UI 浏览器冒烟与视觉几何核验 | 扩充 `scripts/test-ui-smoke.mjs` 并实跑通过：<br>• 保留基线 10 项核心检查（双视图挂载、筛选、推断边开关、项目折叠、回放、缺口点击、检查器、侧栏引导、生产包测试数据隔离）；<br>• 新增按比例缺口带 `boundingBox` 几何比例断言（长缺口像素宽度显著大于短缺口/单点缺口，且位于轨道有效区间内）；<br>• 新增检查器多跳绑定证据链与溯源字段可见性断言；<br>• 新增回放游标处于缺口区间时的警示文案断言；<br>• `pageerror` 与未捕获异常数量严格为 `0`。 | `npm run build && CHROMIUM_PATH=<chromium-executable> npm run test:ui` 退出码 `0`。 |
| `G-W2-03` | 构建产物、插件规范与仓库卫生门禁 | 1. `npm run typecheck`、`npm run build`、`orca plugin validate .` 全部退出码 `0`；<br>2. `dist/assets/*.js` 不包含任何 `tests/fixtures/synthetic.ts` 标记字符串；<br>3. `orca-plugin.json` 仍保持零 Hook、仅 `agent:read` 与 `workspace:read` 两个只读能力；<br>4. 全仓提交历史与工作树零 `.db`/`.envrc`/`dist/`/`dist-mock/`、零本地绝对路径、零私有席位代号或凭据泄露。 | `npm run typecheck && npm run build && orca plugin validate .` + 全量 `git diff upstream/main...HEAD` 卫生审计。 |
| `G-W2-04` | 独立盲审报告落盘 | 对每个 Wave 1 / Wave 2 PR 按 [docs/collaboration.md](../collaboration.md) 第 5 节门禁清单出具结构化评审结论（含问题分级 `P0/P1/P2`、精确文件路径与行号、复现命令及退出码、`PASS / FAIL` 裁决），并将阶段总结落盘至 `docs/qa/`。 | PR Review 记录与 `docs/qa/` 验收报告完备可追溯。 |

---

## 4. Wave 0 基线实跑验证记录（`07f5d59`）

以下验证均在基于 `upstream/main`（`07f5d59`）切出的 `test/phase1-ci-matrix` 分支上实跑确认：

| 序号 | 验证命令 | 退出码 | 实跑结果摘要 |
| --- | --- | --- | --- |
| 1 | `npm run typecheck` | `0` | `tsc --noEmit` 零类型错误通过。 |
| 2 | `npm test` | `0` | `node --import tsx --test tests/unit/*.test.ts`：共 23 条单测，23 通过 / 0 失败。 |
| 3 | `npm run build` | `0` | 生成 `dist/worker.mjs`、`dist/editor/index.html`、`dist/panel/index.html` 及静态资源包，生产包已隔离合成 fixture。 |
| 4 | `orca plugin validate .` | `0` | `orca-plugin.json: ok`（`local.seat-observer 0.1.0 (trusted-worker)`，只读能力与贡献点校验通过）。 |
| 5 | `CHROMIUM_PATH=<chromium-executable> npm run test:ui` | `0` | `PASS: 10 browser checks: surfaces, filters, inference, fold, replay, gap, evidence, side panel, production fixture isolation.` |
