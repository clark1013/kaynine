use kaynine::core::ids::SessionId;
use kaynine::core::policy::AllowAllPolicy;
use kaynine::providers::catalog::ModelCatalog;
use kaynine::runtime::service::AgentRuntime;
use kaynine::store::sqlite::SqliteStore;
use kaynine::tools::files::FileTools;
use kaynine::tools::process::ProcessTool;

#[test]
fn facade_reexports_every_crate() {
    let _policy = AllowAllPolicy;
    let _session = SessionId::generate();

    fn assert_names(
        _: &AgentRuntime,
        _: &SqliteStore,
        _: &FileTools,
        _: &ProcessTool,
        _: &ModelCatalog,
    ) {
    }
    let _ = assert_names as fn(
        &AgentRuntime,
        &SqliteStore,
        &FileTools,
        &ProcessTool,
        &ModelCatalog,
    );
}
