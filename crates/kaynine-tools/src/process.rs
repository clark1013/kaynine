//! Subprocess tool (SPEC §3.5, §14.5): `run_command` with timeout and
//! cancellation propagation.
//!
//! v0.1 kill semantics are best-effort: on Unix the child is started in its
//! own process group (`process_group(0)`) and killed via `start_kill()` +
//! `kill_on_drop(true)`, which terminates the leader reliably but may leave
//! grandchildren alive; on Windows `kill_on_drop` only terminates the direct
//! child (no job-object support yet). Full group termination is deferred.

use kaynine_core::error::ToolError;
use kaynine_core::tool::{
    Capability, Concurrency, PreparedToolCall, Tool, ToolContext, ToolExecutionContext, ToolOutput,
    ToolSpec,
};
use serde_json::Value;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

pub struct ProcessTool {
    default_timeout: Duration,
}

impl ProcessTool {
    pub fn new(default_timeout: Duration) -> Self {
        Self { default_timeout }
    }
}

#[async_trait::async_trait]
impl Tool for ProcessTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "run_command".into(),
            description: "在沙箱工作目录运行子进程,采集 stdout/stderr/exit code".into(),
            parameters_schema: serde_json::json!({
                "type": "object",
                "properties": {
                    "program": {"type": "string"},
                    "args": {"type": "array", "items": {"type": "string"}},
                    "cwd": {"type": "string"},
                    "timeout_ms": {"type": "integer"}
                },
                "required": ["program"]
            }),
            concurrency: Concurrency::Sequential,
        }
    }

    async fn prepare(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<PreparedToolCall, ToolError> {
        let program = arguments
            .get("program")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::InvalidArguments("program must be a string".into()))?
            .to_string();
        if program.trim().is_empty() {
            return Err(ToolError::InvalidArguments(
                "program must be non-empty".into(),
            ));
        }
        let cwd = match arguments.get("cwd").and_then(Value::as_str) {
            Some(dir) => PathBuf::from(dir),
            None => std::env::current_dir()
                .map_err(|e| ToolError::InvalidArguments(format!("cwd resolve failed: {e}")))?,
        };
        Ok(PreparedToolCall {
            call_id: context.call_id.clone(),
            name: self.spec().name,
            arguments,
            capabilities: vec![Capability::ProcessSpawn {
                program: program.clone(),
                cwd,
            }],
        })
    }

    async fn execute(
        &self,
        call: PreparedToolCall,
        context: ToolExecutionContext,
    ) -> Result<ToolOutput, ToolError> {
        let (program, cwd) = match call.capabilities.first() {
            Some(Capability::ProcessSpawn { program, cwd }) => (program.clone(), cwd.clone()),
            _ => {
                return Err(ToolError::Execution(
                    "missing ProcessSpawn capability".into(),
                ))
            }
        };
        let args: Vec<String> = call
            .arguments
            .get("args")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let timeout = match call.arguments.get("timeout_ms").and_then(Value::as_i64) {
            Some(ms) if ms > 0 => Duration::from_millis(ms as u64),
            _ => self.default_timeout,
        };

        let mut cmd = tokio::process::Command::new(&program);
        cmd.args(&args)
            .current_dir(&cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        {
            // Own process group so the leader can be signalled without
            // taking down the host (tokio::process::Command mirrors
            // std::os::unix::process::CommandExt::process_group).
            cmd.process_group(0);
        }
        let child = cmd
            .spawn()
            .map_err(|e| ToolError::Execution(format!("spawn failed: {e}")))?;

        // Pin the wait future: dropping it on cancel/timeout drops the Child,
        // and `kill_on_drop(true)` sends SIGKILL / TerminateProcess to it.
        let mut wait = Box::pin(child.wait_with_output());
        tokio::select! {
            biased;
            _ = context.cancel.cancelled() => Err(ToolError::Cancelled),
            _ = tokio::time::sleep(timeout) => {
                Err(ToolError::Execution(format!("timed out after {timeout:?}")))
            }
            out = &mut wait => match out {
                Ok(o) => {
                    let code = o.status.code().map(|c| c.to_string()).unwrap_or_else(|| "signal".into());
                    Ok(ToolOutput {
                        is_error: !o.status.success(),
                        text: format!(
                            "exit={}\nstdout:\n{}\nstderr:\n{}",
                            code,
                            String::from_utf8_lossy(&o.stdout),
                            String::from_utf8_lossy(&o.stderr)
                        ),
                    })
                }
                Err(e) => Err(ToolError::Execution(e.to_string())),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaynine_core::ids::{RunId, SessionId, ToolCallId, TurnId};
    use tokio_util::sync::CancellationToken;

    fn ctx() -> ToolContext {
        ToolContext {
            session_id: SessionId::from("s"),
            run_id: RunId::from("r"),
            turn_id: TurnId::from("t"),
            call_id: ToolCallId::from("c1"),
        }
    }

    fn exec_ctx(cancel: CancellationToken) -> ToolExecutionContext {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        ToolExecutionContext {
            cancel,
            progress: tx,
        }
    }

    async fn run(
        tool: &ProcessTool,
        args: Value,
        cancel: Option<CancellationToken>,
    ) -> Result<ToolOutput, ToolError> {
        let prepared = tool.prepare(args, &ctx()).await.unwrap();
        tool.execute(prepared, exec_ctx(cancel.unwrap_or_default()))
            .await
    }

    fn tool() -> ProcessTool {
        ProcessTool::new(Duration::from_secs(10))
    }

    #[tokio::test]
    async fn prepare_rejects_empty_program() {
        let err = tool()
            .prepare(serde_json::json!({"program": "  "}), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }

    #[tokio::test]
    async fn echo_command_captures_output() {
        let out = run(
            &tool(),
            serde_json::json!({"program": "/bin/sh", "args": ["-c", "echo hi"], "cwd": "/tmp"}),
            None,
        )
        .await
        .unwrap();
        assert!(!out.is_error);
        assert!(out.text.contains("exit=0"), "{}", out.text);
        assert!(out.text.contains("hi"));
    }

    #[tokio::test]
    async fn nonzero_exit_is_error_output() {
        let out = run(
            &tool(),
            serde_json::json!({"program": "/bin/sh", "args": ["-c", "echo boom >&2; exit 3"], "cwd": "/tmp"}),
            None,
        )
        .await
        .unwrap();
        assert!(out.is_error);
        assert!(out.text.contains("exit=3"));
        assert!(out.text.contains("boom"));
    }

    #[tokio::test]
    async fn timeout_kills_process() {
        let start = std::time::Instant::now();
        let err = run(
            &tool(),
            serde_json::json!({"program": "/bin/sh", "args": ["-c", "sleep 10"], "cwd": "/tmp", "timeout_ms": 300}),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, ToolError::Execution(ref m) if m.contains("timed out")),
            "{err:?}"
        );
        assert!(start.elapsed() < Duration::from_secs(3));
    }

    #[tokio::test]
    async fn cancel_propagates_quickly() {
        let token = CancellationToken::new();
        let tool = tool();
        let child_token = token.clone();
        let handle = tokio::spawn(async move {
            run(
                &tool,
                serde_json::json!({"program": "/bin/sh", "args": ["-c", "sleep 30"], "cwd": "/tmp"}),
                Some(child_token),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let start = std::time::Instant::now();
        token.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("cancel returned within 1s")
            .expect("task joined");
        assert!(matches!(result, Err(ToolError::Cancelled)));
        assert!(start.elapsed() < Duration::from_secs(1));
    }
}
