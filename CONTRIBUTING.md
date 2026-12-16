# 贡献指南

感谢你愿意为 feapder-enhanced 做贡献。代码规范见 [AGENTS.md](AGENTS.md)，本文说明从准备环境到合并发布的流程。

## 准备环境

1. 安装 [uv](https://docs.astral.sh/uv/getting-started/installation/)。
2. 克隆仓库并安装全部依赖：

   ```shell
   git clone https://github.com/gyj126/feapder-enhanced.git
   cd feapder-enhanced
   uv sync --all-extras
   ```

3. 需要跑集成测试时，启动测试服务（MySQL、Redis、Kafka、InfluxDB）：

   ```shell
   docker compose -f tests/docker-compose.yml up -d
   ```

4. 建议让 `git blame` 跳过全量格式化提交：

   ```shell
   git config blame.ignoreRevsFile .git-blame-ignore-revs
   ```

## 开发流程

1. 先开 issue 讨论较大的功能或不兼容变更，小的修复可以直接提 PR。
2. 外部贡献者先 fork 仓库；维护者直接在本仓库建分支。分支从最新的 `master` 创建，按类型命名：`feat/xxx`、`fix/xxx`、`docs/xxx`、`refactor/xxx`、`chore/xxx`。
3. 编码时遵守 [AGENTS.md](AGENTS.md)，并补充测试。
4. 提交前在本地跑通全部检查：

   ```shell
   uv run ruff check && uv run ruff format --check && uv run ty check && uv run pytest
   ```

   改动涉及数据库、队列或监控时，再跑一次 `uv run pytest -m integration`。
5. 推送分支并向 `master` 发起 PR，按模板填写说明。
6. CI 全部通过、评审通过后，由维护者以 squash 方式合并。

## 提交信息与 PR 标题

`master` 只接受 squash 合并，PR 标题就是最终的提交信息，格式遵循 [Conventional Commits](https://www.conventionalcommits.org/zh-hans/)，描述用中文：

```text
<type>(<scope>): <描述>
```

- `type`：`feat`、`fix`、`docs`、`style`、`refactor`、`perf`、`test`、`build`、`ci`、`chore`
- `scope` 可选，写受影响的模块，如 `batch_spider`、`monitor`、`cmdline`
- 不兼容变更在类型后加 `!`，如 `feat(monitor)!: 监控迁移至 InfluxDB 2.x`，并在 PR 描述中写明迁移方式
- 一个 PR 只做一件事；无关的重构、格式调整另开 PR

示例：

```text
fix(batch_spider): 修复批次超时误报
feat(pipeline): 新增 Kafka 管道
docs: 补充 FileSpider 去重说明
```

## 测试要求

- 修复 bug 必须附带回归测试，测试在修复前应当失败。
- 新功能必须有单元测试，放在 `tests/unit/`。
- 依赖外部服务的测试放在 `tests/integration/`，并标记 `@pytest.mark.integration`；默认的 `uv run pytest` 不会运行它们，CI 会单独运行。

## 依赖管理

```shell
uv add <pkg>                      # 运行时依赖
uv add --optional <extra> <pkg>   # 可选依赖，如 render、kafka
uv add --dev <pkg>                # 开发依赖
```

`pyproject.toml` 和 `uv.lock` 的改动随 PR 一起提交，`uv.lock` 不手工编辑。新增运行时依赖前请先在 PR 中说明理由。

## 文档要求

- `docs/` 记录增强版特有的功能和架构决策，通用用法以官方文档为准，不要复制官方文档。
- 用户能感知到的变化，需要更新 README 中“与官方 feapder 的差异”一节。
- 不兼容变更必须写进 README 的不兼容变更表。
- 将用户可感知的变化归入 [CHANGELOG.md 的 Unreleased](CHANGELOG.md#unreleased)，说明影响和必要的升级操作。同一变化合并为一条，可在发版前集中整理。无需逐条抄录提交，也不用记录纯重构、格式、测试或文档调整。
- 只有影响长期设计且存在重要取舍时，才按[架构决策记录（ADR）](docs/adr/README.md)的约定新增或替代决策。日常修复沿用已有决策即可。

## 同步上游

上游 feapder 发布新版本后：

1. 从 `master` 建分支 `chore/upstream-x.y.z`，合并上游对应的 tag 并解决冲突。
2. 跑通全部检查，提 PR，标题为 `chore(upstream): 同步上游 x.y.z`。
3. 合并后按下文发布 `x.y.z.1`。

## 版本与发布

版本号由上游版本号加第四位组成，例如 `1.9.3.1` 基于上游 `1.9.3`，增强版自身的后续发布依次递增第四位。

发布由维护者执行：

1. 建分支执行 `uv version <新版本号>`。核对自上个版本以来的用户可见变化，将 `Unreleased` 的内容移到带版本号、Release 链接和发布日期（北京时间）的新章节，保留空的 `Unreleased` 标题。
2. 提 PR，标题为 `chore(release): 发布 <新版本号>`，合并到 `master`。在该合并提交上创建 GitHub Release，tag 为 `v<新版本号>`，直接复用变更日志中该版本的正文。正文中的仓库文件链接使用对应标签的完整 URL，方便从 Release 打开。
3. Release 发布后，`publish` 工作流会校验 tag 与包版本一致，用 `uv build` 构建，并通过 PyPI Trusted Publishing 发布。

## 许可证

提交贡献即表示你同意以 [MIT 协议](./LICENSE) 授权你的代码。
