## 变更说明

<!-- 做了什么、为什么做。PR 标题即最终提交信息，格式见 CONTRIBUTING.md -->

## 关联 issue

<!-- 如 Closes #123，没有可删除本节 -->

## 行为影响

<!-- 用户可感知的行为变化；没有则写“无” -->

## 检查清单

- [ ] `uv run ruff check` 与 `uv run ruff format --check` 通过
- [ ] `uv run ty check` 通过
- [ ] `uv run pytest` 通过；涉及外部服务时 `uv run pytest -m integration` 也通过
- [ ] 修复 bug 附带了回归测试，新功能附带了单元测试
- [ ] 新增或改动的函数符合 AGENTS.md（类型注解、docstring、显式返回、卫语句）
- [ ] 新增的 `noqa` / `ty: ignore` 都注明了原因
- [ ] 用户可感知的变化已更新 README 的差异部分
- [ ] 不兼容变更已在标题加 `!`，并写入 README 的不兼容变更表
