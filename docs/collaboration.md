# BotsVisualization 协作规范

本规范约定主仓与 Fork 仓的多人并行开发流程，目标是：**接口清晰、并行不冲突、评审可追溯**。

---

## 1. 仓库与分支模型

- **主仓**：`JasonQWJ/BotsVisualization`（默认分支 `main`）
  - 禁止直接向 `main` 推送业务功能提交，所有变更通过 **Fork → Pull Request → 评审 → Squash Merge** 合入。
- **Fork 仓**：每位贡献者在各自 Fork 中开发，**保持 Fork 的 `main` 分支与 `upstream/main` 一致**，每个任务单独切特性分支：
  - 分支命名：`feat/<scope>-<topic>`、`fix/<scope>-<topic>`、`docs/<topic>`、`test/<topic>`、`chore/<topic>`
  - 示例：`feat/worker-session-adapter`、`feat/ui-timeline-bands`、`docs/qa-phase1-report`

### 基线目录结构（V2 骨架）

```text
BotsVisualization/
├── orca-plugin.json          # 插件清单（契约/公共文件）
├── package.json              # 依赖与脚本（公共文件）
├── package-lock.json         # 锁文件（公共文件）
├── tsconfig.json             # TS 配置（公共文件）
├── vite.config.ts            # 构建配置（公共文件）
├── .gitignore
├── README.md
├── .github/                  # CODEOWNERS / PR 模板 / CI
├── docs/
│   ├── collaboration.md      # 本协作规范
│   └── qa/                   # 独立评审报告与验收记录
├── scripts/
│   ├── build.mjs             # 生产构建与产物整理
│   ├── probe-schema.ts       # 只读 schema 探测脚本
│   └── test-ui-smoke.mjs     # UI 冒烟与生产包隔离检查
├── src/
│   ├── protocol.ts           # 共享协议与核心类型（契约冻结）
│   ├── vite-env.d.ts         # Vite 类型声明（公共文件）
│   ├── worker/               # 数据与核心层
│   │   ├── index.ts
│   │   ├── scheduler.ts
│   │   ├── adapters/
│   │   ├── domain/
│   │   ├── security/
│   │   └── store/
│   └── ui/                   # 视图与交互层
│       ├── editor/
│       ├── panel/
│       ├── store/
│       ├── locales/
│       └── style.css
└── tests/
    ├── fixtures/             # 合成样本数据
    └── unit/                 # 单元测试与回归测试
```

---

## 2. 角色与模块领地

| GitHub 账号 | Fork 仓库 | 领地目录（单写者边界） | 主要产出 |
| --- | --- | --- | --- |
| `@JasonQWJ` | 主仓 | 冻结契约与根配置：`src/protocol.ts`、`src/vite-env.d.ts`、`orca-plugin.json`、`package.json`、`package-lock.json`、`tsconfig.json`、`vite.config.ts`、`.github/` | 架构基线、契约拍板、终审 Squash Merge、发版 |
| `@xjasonqin-svg` | `BotsVisualization_svg` | **数据与核心层**：`src/worker/`（`adapters/`、`domain/`、`store/`、`security/`、`scheduler.ts`、`index.ts`） | 只读采集、事件仓、投影引擎、安全与退避熔断 |
| `@weijieqin2-lab` | `BotsVisualization_lab` | **视图与交互层**：`src/ui/`（`editor/`、`panel/`、`store/`、`locales/`、`style.css`） | 主区宽画布、侧栏态势条、筛选回放、检查器与交互 |
| `@JasonQ1n` | `BotsVisualization_q1n` | **质量门禁与评审**：`tests/unit/`、`scripts/test-ui-smoke.mjs`、`docs/qa/` | 独立 PR Review、单元/回归/冒烟测试与验收报告 |
| `@newjasonqin-sketch` | `BotsVisualization_sketch` | **文档与底座**：`docs/`（除 `docs/qa/`）、`README.md`、`tests/fixtures/`、`scripts/build.mjs`、`scripts/probe-schema.ts`、`.gitignore` | 文档、合成 Fixture、构建/探测脚本与机动支持 |

> 如某次任务需要跨领地协作，请拆分为多个独立 PR 按依赖顺序合入。修改 `src/protocol.ts` 或根配置前，必须先开独立契约/配置小 PR 合入主仓。

---

## 3. 并行防冲突的 3 条硬规矩

1. **契约先行**
   - 共享数据结构、事件 Schema、消息格式与公共类型（`src/protocol.ts`）必须作为**独立小 PR 先合入主仓**。
   - 契约合入前，上下游模块不自行约定或发明字段；如需修改契约，先提契约变更 PR。
2. **目录级单写者 + 公共文件串行**
   - 原则上单个 PR 只改动自己认领的领地目录。
   - 根配置与共享文件（`orca-plugin.json`、`package.json`、`package-lock.json`、`tsconfig.json`、`vite.config.ts`、`src/protocol.ts`、`src/vite-env.d.ts`、`.github/`）必须**单独开小 PR 串行合入**，其他 Fork 同步 `upstream/main` 后再基于最新基线继续开发。
3. **开工必同步，严禁在 Fork `main` 上直接开发**
   - 每个新任务开工前固定执行：
     ```bash
     git fetch upstream
     git checkout -b <branch-name> upstream/main
     ```

---

## 4. 标准 PR 流转闭环

1. **同步基线**：`git fetch upstream`，从 `upstream/main` 切新分支。
2. **开发与自测**：只改本任务范围代码，本地跑通构建、类型检查与相关测试。
3. **推送并提 PR**：推送到各自 Fork 的特性分支，向 `JasonQWJ/BotsVisualization:main` 创建 PR，按 PR 模板填写改动范围、依赖契约与验证结果。
4. **独立评审**：由 `@JasonQ1n`（或指定 Reviewer）基于实际 diff 与验证证据给出评审意见（注明问题分级与 `PASS / FAIL` 结论）；如有修改要求，在原分支补充提交。
5. **终审合并**：CI 绿灯、无冲突、评审问题闭环后，由 `@JasonQWJ` 执行 **Squash Merge** 合入主仓。
6. **同步下一轮**：相关 Fork 拉取最新 `upstream/main`，准备下一项任务。

---

## 5. 评审门禁清单（Reviewer 使用）

- [ ] **范围合规**：改动严格限定在声明的领地内，未夹带无关修改或格式化噪音
- [ ] **契约对齐**：接口、字段与主仓已冻结契约一致，未私自修改共享协议
- [ ] **公共文件**：若涉及根配置 / 依赖 / 锁文件 / `src/protocol.ts` / `orca-plugin.json`，是否为独立小 PR
- [ ] **验证充分**：包含可复现的测试或验证输出，关键边界与错误路径有覆盖
- [ ] **安全卫生**：无本地绝对路径、密钥、Token、临时产物或调试垃圾文件

---

## 6. 主仓建议配套保护（由 `@JasonQWJ` 配置）

- 开启 `main` 分支保护（Ruleset）：禁止直接 push、禁止 force push、合并前必须经过 Pull Request 且 CI 检查通过。
- 保留 `.github/CODEOWNERS`（当前为 `* @JasonQWJ`）与 `.github/pull_request_template.md`。
- 每次调整目录结构或新增顶层模块时，同步更新第 1 节基线目录结构与第 2 节领地路径。
