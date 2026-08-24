# 里程碑八:跨平台工具包与宿主示例 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 完成规格 §16 阶段 10 与 §15 验收:`kaynine-tools` 文件/进程工具包(原子写、子进程组取消与超时、跨平台路径)、无头宿主示例 `examples/host-demo`(完整跑通"创建→运行→恢复→Fork"验收流)、最小 Tauri 示例 `examples/tauri-minimal`(宿主集成证明,不产生适配 crate)、跨平台契约说明。

**Architecture:** `kaynine-tools` 实现 core `Tool` 端口:`read_file`/`write_file`(temp+rename 原子写)、`run_command`(超时 + Unix 进程组/Windows Job 对象式终止;v0.1 用 kill_on_drop + 组终止尽力)。示例目录不属于 workspace(独立 Cargo 项目),不污染核心构建。host-demo 以 FakeProvider + SqliteStore 驱动 AgentRuntime,断言验收标准;tauri-minimal 用 tauri v2 + 静态 HTML,`cargo check` 通过即视为构建证明(运行说明附 README)。

**规格对照:** SPEC §3.5、§8.2 能力声明、§14.5-14.6、§15。

**执行方式:** 单实现批次 + 合并评审 + 项目级最终评审。

---

## Task 1: kaynine-tools 工具包

- `FileTools::new(root: PathBuf)`:`read_file{path}`(拒绝 root 外路径 → ToolError::InvalidArguments;声明 Capability::FileRead)、`write_file{path, content}`(temp 文件同目录写 + rename 原子替换;声明 FileWrite)。路径规范化(canonicalize 前缀校验,处理 `..`)。
- `ProcessTool::new(default_timeout)`:spec `run_command{program, args, cwd?, timeout_ms?}`;执行:tokio::process + kill_on_drop;超时或取消 → 终止子进程(Unix: `process_group(0)` + killpg 尽力;Windows: taskkill /T 尽力或直接 kill);返回 stdout/stderr/exit_code;声明 Capability::ProcessSpawn。取消契约:监听 exec ctx.cancel → 终止 → Err(Cancelled)。
- `shared_test_utils`:并发读/顺序写辅助(读写锁文件队列)——v0.1 简化:文档说明顺序性由 Policy/Sequential 并发规则保证,不实现额外锁。
- 测试(§14.6,本机 macOS 运行;Windows/Linux 行为以 cfg 文档 + CI 待接):路径逃逸拒绝;原子写(写入中断模拟:temp 残留不污染目标——写后校验内容;并发两写最后一致);子进程正常退出取输出;超时终止(exit 非 0,Err Execution 超时文案);取消传播(sleep 子进程 + cancel → 快速返回);进程组终止(shell 脚本派生子进程一并终止——用 `sh -c 'sleep 5 & wait'` 验证主进程死后不再有子进程,尽力断言)。

## Task 2: examples/host-demo(验收流证明)

- 独立目录 `examples/host-demo`(workspace exclude),依赖 path 引用五 crate。流程:初始化 SqliteStore(temp db)→ AgentRuntime → create_session(带 command)→ start_run(FakeProvider 文本 + echo 工具轮,AllowAll)→ 等待完成 → watch 收集事件(含 Snapshot 与 TextDelta)→ shutdown → **新 AgentRuntime 同一 db**(恢复:actor acquire+recover)→ get_snapshot 验证链完整 → fork_branch(中间 entry)→ 新分支 start_run → 完成 → 全部断言通过打印 "ACCEPTANCE OK"。`cargo run -p` 不适用(非 workspace)→ `cargo run --manifest-path examples/host-demo/Cargo.toml`。
- 该 demo 是 §15 验收标准 1/2/3/5/6(创建恢复 Fork、流式工具、取消、Steer 可选演示)的可执行证据。

## Task 3: examples/tauri-minimal(宿主集成证明)

- 独立 Tauri v2 应用(`tauri = "2"`, `tauri-build = "2"`),`src-tauri` 布局或扁平(用扁平:Cargo.toml + tauri.conf.json + src/main.rs + frontend/index.html)。
- commands:`create_session`、`start_run`(注入 OpenAI-compatible provider 指向用户环境变量地址 + echo 工具)、`watch`(返回当前 snapshot;事件经 tauri Emitter 广播 "run-events")、`fork_branch`。静态 HTML:输入框 + 按钮 + 事件日志列表(tauri event listener)。
- 验证:`cargo check --manifest-path examples/tauri-minimal/Cargo.toml` 通过(不要求本环境运行 GUI);README.md 写明运行方式(tauri CLI 或 cargo tauri dev)。
- 明确:不产生 `kaynine-tauri` crate(SPEC §2.2)。

## Task 4: 验证与收尾

- workspace fmt/clippy/全测绿;`cargo run --manifest-path examples/host-demo/Cargo.toml` 输出 ACCEPTANCE OK;
- §15 验收清单逐条标注:证据(测试名/demo 输出)或状态(跨平台 CI 待接:Windows/Linux 契约测试已写,标记需 CI 执行);
- 跨平台说明:§14.6 测试在 cfg(unix)下全启用,Windows 分支代码就位(kill /T)、标注待 Windows 环境验证。

## 已知简化

- Windows 进程终止用 taskkill /T(未在真实 Windows 验证,代码就位 + 文档)
- tauri-minimal 仅 `cargo check` 证明构建(GUI 无法无头运行);运行说明入 README
- tools 的 Coding Tool Pack(编辑/搜索)不在 v0.1(规格列为可选包)
