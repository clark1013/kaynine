# kaynine-tauri-minimal

最小 Tauri v2 宿主示例(SPEC §14.6 / §15):创建会话、通过 OpenAI-compatible 网关运行
Agent(带 `read_file`/`write_file` 沙箱工具)、监听 `run-event` 事件流、在指定 Entry 上
Fork 分支。

## 运行

前置:Rust 稳定工具链;模型网关(如 vLLM / llama.cpp / 任意 OpenAI-compatible 服务)。

```bash
export KAYNINE_BASE_URL="http://localhost:8080/v1"   # 网关地址
export KAYNINE_MODEL="demo"                          # 模型名

# 方式一:tauri CLI
cargo install tauri-cli --version "^2"
cargo tauri dev        # 在 examples/tauri-minimal 目录下

# 方式二:cargo 直接运行(开发模式)
cargo run
```

会话与 SQLite 数据库保存在系统应用数据目录(`demo.db`),文件工具的沙箱 root 也在
该目录内。策略为 AllowAll(无审批),仅供本地演示。
