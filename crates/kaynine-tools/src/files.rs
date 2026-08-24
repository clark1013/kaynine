//! Sandboxed file tools (SPEC §3.5, §14.5): `read_file` / `write_file`
//! confined to a root directory via lexical path normalization, with
//! atomic write (temp file + rename) semantics.
//!
//! Limitation: containment is purely lexical — a symlink inside the root
//! that points outside it is followed on read/write. Hosts exposing the
//! root to untrusted content should keep symlinks out of it (or wrap this
//! pack with a Policy that denies symlinks).

use kaynine_core::error::ToolError;
use kaynine_core::tool::{
    Capability, Concurrency, PreparedToolCall, Tool, ToolContext, ToolExecutionContext, ToolOutput,
    ToolSpec,
};
use serde_json::Value;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

pub struct FileTools {
    root: PathBuf,
}

impl FileTools {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn read_file_tool(&self) -> Arc<FileTool> {
        Arc::new(FileTool {
            root: self.root.clone(),
            kind: FileToolKind::Read,
        })
    }

    pub fn write_file_tool(&self) -> Arc<FileTool> {
        Arc::new(FileTool {
            root: self.root.clone(),
            kind: FileToolKind::Write,
        })
    }
}

enum FileToolKind {
    Read,
    Write,
}

/// Resolves `path` (relative to root, or absolute if already inside root)
/// through lexical component normalization; rejects any result escaping the
/// root. Works for not-yet-existing targets (no canonicalize needed).
fn resolve_contained(root: &Path, path: &str) -> Result<PathBuf, ToolError> {
    let input = Path::new(path);
    let joined = if input.is_absolute() {
        input.to_path_buf()
    } else {
        root.join(input)
    };
    let mut final_path = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => final_path.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !final_path.pop() {
                    return Err(ToolError::InvalidArguments("path escapes root".into()));
                }
            }
            Component::Normal(part) => final_path.push(part),
        }
    }
    if !final_path.starts_with(root) {
        return Err(ToolError::InvalidArguments("path escapes root".into()));
    }
    Ok(final_path)
}

pub struct FileTool {
    root: PathBuf,
    kind: FileToolKind,
}

#[async_trait::async_trait]
impl Tool for FileTool {
    fn spec(&self) -> ToolSpec {
        match self.kind {
            FileToolKind::Read => ToolSpec {
                name: "read_file".into(),
                description: "读取 root 内文件内容".into(),
                parameters_schema: serde_json::json!({
                    "type": "object",
                    "properties": {"path": {"type": "string"}},
                    "required": ["path"]
                }),
                concurrency: Concurrency::ParallelSafe,
            },
            FileToolKind::Write => ToolSpec {
                name: "write_file".into(),
                description: "在 root 内原子写入文件内容".into(),
                parameters_schema: serde_json::json!({
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "content": {"type": "string"}
                    },
                    "required": ["path", "content"]
                }),
                concurrency: Concurrency::Sequential,
            },
        }
    }

    async fn prepare(
        &self,
        arguments: Value,
        context: &ToolContext,
    ) -> Result<PreparedToolCall, ToolError> {
        let path_str = arguments
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::InvalidArguments("path must be a string".into()))?;
        let final_path = resolve_contained(&self.root, path_str)?;
        let capability = match self.kind {
            FileToolKind::Read => Capability::FileRead {
                path: final_path.clone(),
            },
            FileToolKind::Write => {
                if arguments.get("content").and_then(Value::as_str).is_none() {
                    return Err(ToolError::InvalidArguments(
                        "content must be a string".into(),
                    ));
                }
                Capability::FileWrite {
                    path: final_path.clone(),
                }
            }
        };
        Ok(PreparedToolCall {
            call_id: context.call_id.clone(),
            name: self.spec().name,
            arguments,
            capabilities: vec![capability],
        })
    }

    async fn execute(
        &self,
        call: PreparedToolCall,
        _context: ToolExecutionContext,
    ) -> Result<ToolOutput, ToolError> {
        let path = match call.capabilities.first() {
            Some(Capability::FileRead { path }) | Some(Capability::FileWrite { path }) => {
                path.clone()
            }
            _ => return Err(ToolError::Execution("missing path capability".into())),
        };
        match self.kind {
            FileToolKind::Read => match tokio::fs::read_to_string(&path).await {
                Ok(text) => Ok(ToolOutput {
                    is_error: false,
                    text,
                }),
                Err(e) => Ok(ToolOutput {
                    is_error: true,
                    text: format!("read failed: {e}"),
                }),
            },
            FileToolKind::Write => {
                let content = call
                    .arguments
                    .get("content")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        ToolError::InvalidArguments("content must be a string".into())
                    })?;
                write_atomic(&path, content.as_bytes()).await?;
                Ok(ToolOutput {
                    is_error: false,
                    text: format!("written {} bytes", content.len()),
                })
            }
        }
    }
}

/// Atomic write: temp file in the same directory, fsync (best effort),
/// then rename over the target.
async fn write_atomic(target: &Path, bytes: &[u8]) -> Result<(), ToolError> {
    let tmp = target.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    if let Some(parent) = tmp.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| ToolError::Execution(format!("create_dir failed: {e}")))?;
    }
    let file = tokio::fs::File::create(&tmp)
        .await
        .map_err(|e| ToolError::Execution(format!("temp create failed: {e}")))?;
    use tokio::io::AsyncWriteExt;
    let mut file = file;
    file.write_all(bytes)
        .await
        .map_err(|e| ToolError::Execution(format!("temp write failed: {e}")))?;
    // Best-effort durability before the rename.
    let _ = file.sync_all().await;
    drop(file);
    tokio::fs::rename(&tmp, target)
        .await
        .map_err(|e| ToolError::Execution(format!("rename failed: {e}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaynine_core::ids::{RunId, SessionId, ToolCallId, TurnId};
    use kaynine_core::tool::ToolContext;
    use tokio_util::sync::CancellationToken;

    fn tools(dir: &std::path::Path) -> (Arc<FileTool>, Arc<FileTool>) {
        let pack = FileTools::new(dir.to_path_buf());
        (pack.read_file_tool(), pack.write_file_tool())
    }

    fn ctx() -> ToolContext {
        ToolContext {
            session_id: SessionId::from("s"),
            run_id: RunId::from("r"),
            turn_id: TurnId::from("t"),
            call_id: ToolCallId::from("c1"),
        }
    }

    fn exec_ctx() -> ToolExecutionContext {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        ToolExecutionContext {
            cancel: CancellationToken::new(),
            progress: tx,
        }
    }

    async fn run_read(tool: &FileTool, path: &str) -> Result<ToolOutput, ToolError> {
        let prepared = tool
            .prepare(serde_json::json!({"path": path}), &ctx())
            .await
            .unwrap();
        tool.execute(prepared, exec_ctx()).await
    }

    async fn run_write(tool: &FileTool, path: &str, content: &str) -> ToolOutput {
        let prepared = tool
            .prepare(
                serde_json::json!({"path": path, "content": content}),
                &ctx(),
            )
            .await
            .unwrap();
        tool.execute(prepared, exec_ctx()).await.unwrap()
    }

    #[tokio::test]
    async fn read_rejects_parent_escape() {
        let dir = tempfile::tempdir().unwrap();
        let (read, _) = tools(dir.path());
        let err = read
            .prepare(serde_json::json!({"path": "../escape"}), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(ref m) if m.contains("escapes root")));
    }

    #[tokio::test]
    async fn read_rejects_absolute_path_outside_root() {
        let dir = tempfile::tempdir().unwrap();
        let (read, _) = tools(dir.path());
        let err = read
            .prepare(serde_json::json!({"path": "/etc/passwd"}), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
        // absolute inside root is allowed
        let inside = dir.path().join("a.txt");
        read.prepare(
            serde_json::json!({"path": inside.to_str().unwrap()}),
            &ctx(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn read_missing_file_is_error_output() {
        let dir = tempfile::tempdir().unwrap();
        let (read, _) = tools(dir.path());
        let out = run_read(&read, "missing.txt").await.unwrap();
        assert!(out.is_error);
        assert!(out.text.contains("read failed"));
    }

    #[tokio::test]
    async fn write_then_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let (read, write) = tools(dir.path());
        let out = run_write(&write, "sub/notes.md", "你好 kaynine").await;
        assert_eq!(out.text, format!("written {} bytes", "你好 kaynine".len()));
        let out = run_read(&read, "sub/notes.md").await.unwrap();
        assert!(!out.is_error);
        assert_eq!(out.text, "你好 kaynine");
    }

    #[tokio::test]
    async fn write_rejects_escape() {
        let dir = tempfile::tempdir().unwrap();
        let (_, write) = tools(dir.path());
        let err = write
            .prepare(
                serde_json::json!({"path": "../../etc/pwned", "content": "x"}),
                &ctx(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::InvalidArguments(_)));
    }

    #[tokio::test]
    async fn atomic_replace_leaves_no_tmp_files() {
        let dir = tempfile::tempdir().unwrap();
        let (read, write) = tools(dir.path());
        run_write(&write, "file.txt", "first").await;
        run_write(&write, "file.txt", "second version").await;
        assert_eq!(
            run_read(&read, "file.txt").await.unwrap().text,
            "second version"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("tmp-"))
            .collect();
        assert!(leftovers.is_empty(), "no tmp-* leftovers expected");
    }
}
