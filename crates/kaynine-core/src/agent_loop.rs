use crate::assembler::{Assembled, AssemblyError, ResponseAssembler};
use crate::budget::{evaluate, BudgetPolicy, BudgetVerdict};
use crate::chain::project_and_validate;
use crate::error::{ProviderError, RunFailureReason, ToolError};
use crate::event::{EventEnvelope, RealtimeEvent};
use crate::ids::{BranchId, ModelId, RunId, SessionId, ToolCallId, TurnId};
use crate::message::{ContentBlock, FinishReason, Message, ToolResultPayload};
use crate::policy::{
    ApprovalDecision, ApprovalHandler, ApprovalRequest, Decision, Policy, PolicyRequest,
    SteerSource,
};
use crate::prompt::{PromptComposer, PromptContext};
use crate::provider::{
    validate_request_capabilities, CredentialProvider, GenerationOptions, ModelCapabilities,
    ModelMessage, ModelProvider, ModelRequest, ProviderEvent, ProviderStream, ReasoningLevel,
    TokenCounter,
};
use crate::skill::SkillRegistry;
use crate::tool::{
    Concurrency, PreparedToolCall, Tool, ToolContext, ToolExecutionContext, ToolProgress, ToolSpec,
};
use async_trait::async_trait;
use futures::{future::join_all, StreamExt};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[async_trait]
pub trait RunHooks: Send + Sync {
    async fn on_turn_started(&self, _turn: u32) -> Result<(), RunFailureReason> {
        Ok(())
    }
    async fn on_assistant_message(&self, _message: &Message) -> Result<(), RunFailureReason> {
        Ok(())
    }
    async fn on_tool_calls_planned(
        &self,
        _calls: &[(ToolCallId, String, serde_json::Value)],
    ) -> Result<(), RunFailureReason> {
        Ok(())
    }
    async fn on_tool_results(
        &self,
        _results: &[ToolResultPayload],
    ) -> Result<(), RunFailureReason> {
        Ok(())
    }
    async fn on_turn_completed(
        &self,
        _turn: u32,
        _finish_reason: FinishReason,
    ) -> Result<(), RunFailureReason> {
        Ok(())
    }
    async fn on_steer_applied(&self, _contents: &[String]) -> Result<(), RunFailureReason> {
        Ok(())
    }
}

pub struct NoopHooks;

impl RunHooks for NoopHooks {}

pub struct LoopParams {
    pub session_id: SessionId,
    pub branch_id: BranchId,
    pub run_id: RunId,
    pub provider: Arc<dyn ModelProvider>,
    pub token_counter: Arc<dyn TokenCounter>,
    pub credentials: Arc<dyn CredentialProvider>,
    pub tools: Vec<Arc<dyn Tool>>,
    pub model: ModelId,
    pub reasoning: ReasoningLevel,
    pub generation: GenerationOptions,
    pub capabilities: ModelCapabilities,
    pub system_prompt: String,
    /// When set, the system prompt is recomposed via this composer at every
    /// turn start (SPEC §9); `system_prompt` above is the static fallback.
    pub prompt: Option<Arc<PromptComposer>>,
    /// Skill registry exposed to custom prompt layers via PromptContext.
    /// Hosts that want the catalog in the prompt add SkillCatalogLayer to
    /// the composer themselves.
    pub skills: Option<Arc<SkillRegistry>>,
    /// Agent definition id carried into PromptContext.
    pub definition_id: String,
    pub history: Vec<Message>,
    pub provider_options: serde_json::Value,
    pub budget: BudgetPolicy,
    pub events: mpsc::Sender<EventEnvelope<RealtimeEvent>>,
    pub cancel: CancellationToken,
    pub max_turns: Option<u32>,
    pub hooks: Arc<dyn RunHooks>,
    pub cancel_grace: std::time::Duration,
    pub policy: Arc<dyn Policy>,
    pub approval: Option<Arc<dyn ApprovalHandler>>,
    pub steer: Option<Arc<dyn SteerSource>>,
}

#[derive(Debug)]
pub enum LoopOutcome {
    Completed {
        messages: Vec<Message>,
    },
    Failed {
        reason: RunFailureReason,
        messages: Vec<Message>,
    },
    Cancelled {
        messages: Vec<Message>,
    },
}

const CANCELLED_BEFORE_START_TEXT: &str = "工具在执行前被取消";

pub async fn run_agent_loop(params: LoopParams) -> LoopOutcome {
    let seq = Arc::new(AtomicU64::new(0));
    let mut produced: Vec<Message> = Vec::new();

    emit(&params, &seq, RealtimeEvent::RunStarted).await;

    let chain = match project_and_validate(&params.history) {
        Ok(chain) => chain,
        Err(error) => {
            tracing::warn!(?error, "chain validation failed");
            return finish(
                &params,
                &seq,
                LoopOutcome::Failed {
                    reason: RunFailureReason::Internal,
                    messages: produced,
                },
            )
            .await;
        }
    };

    let specs: Vec<ToolSpec> = params.tools.iter().map(|t| t.spec()).collect();

    let outcome = drive_turns(&params, &seq, &specs, chain, &mut produced).await;

    finish(&params, &seq, outcome).await
}

async fn drive_turns(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    specs: &[ToolSpec],
    mut chain: Vec<ModelMessage>,
    produced: &mut Vec<Message>,
) -> LoopOutcome {
    let mut turn: u32 = 0;
    loop {
        turn += 1;
        if let Some(max) = params.max_turns {
            if turn > max {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Internal,
                    messages: std::mem::take(produced),
                };
            }
        }

        let system_prompt = match &params.prompt {
            Some(composer) => {
                let context = PromptContext {
                    session_id: params.session_id.clone(),
                    run_id: params.run_id.clone(),
                    turn,
                    definition_id: params.definition_id.clone(),
                    skill_catalog: params
                        .skills
                        .as_ref()
                        .map(|registry| registry.summaries())
                        .unwrap_or_default(),
                };
                match composer
                    .render_system_prompt(&context, Some(&params.provider.id()))
                    .await
                {
                    Ok(prompt) => prompt,
                    Err(error) => {
                        return LoopOutcome::Failed {
                            reason: RunFailureReason::Prompt(error),
                            messages: std::mem::take(produced),
                        }
                    }
                }
            }
            None => params.system_prompt.clone(),
        };

        let request = ModelRequest {
            model: params.model.clone(),
            system_prompt,
            messages: chain.clone(),
            tools: specs.to_vec(),
            reasoning: params.reasoning,
            generation: params.generation.clone(),
            provider_options: params.provider_options.clone(),
        };

        if let Err(reason) =
            validate_request_capabilities(&params.provider.id(), &request, &params.capabilities)
        {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }

        let measurement = match params
            .token_counter
            .count_input(&request, params.credentials.as_ref(), params.cancel.clone())
            .await
        {
            Ok(m) => m,
            Err(ProviderError::Cancelled) => {
                return LoopOutcome::Cancelled {
                    messages: std::mem::take(produced),
                }
            }
            Err(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        if let BudgetVerdict::Exceeded {
            measured_tokens,
            available_tokens,
            source,
        } = evaluate(&params.capabilities, &measurement, &params.budget)
        {
            return LoopOutcome::Failed {
                reason: RunFailureReason::ContextBudgetExceeded {
                    measured_tokens,
                    available_tokens,
                    source,
                },
                messages: std::mem::take(produced),
            };
        }

        if let Err(reason) = params.hooks.on_turn_started(turn).await {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }

        emit(params, seq, RealtimeEvent::TurnStarted { turn }).await;

        let stream = match params
            .provider
            .stream(request, params.credentials.as_ref(), params.cancel.clone())
            .await
        {
            Ok(s) => s,
            Err(ProviderError::Cancelled) => {
                return LoopOutcome::Cancelled {
                    messages: std::mem::take(produced),
                }
            }
            Err(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        let assembled = match consume_stream(params, seq, stream).await {
            StreamOutcome::Assembled(a) => a,
            StreamOutcome::Cancelled => {
                return LoopOutcome::Cancelled {
                    messages: std::mem::take(produced),
                }
            }
            StreamOutcome::Failed(error) => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(error),
                    messages: std::mem::take(produced),
                }
            }
        };

        let (assistant, finish_reason, calls, assistant_blocks) = match assembled {
            Assembled::Complete {
                blocks,
                finish_reason,
                ..
            } => {
                let calls = blocks
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::ToolCall {
                            id,
                            name,
                            arguments,
                        } => Some((id.clone(), name.clone(), arguments.clone())),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                (
                    Message::Assistant {
                        blocks: blocks.clone(),
                        finish_reason,
                        truncated: false,
                    },
                    finish_reason,
                    calls,
                    blocks,
                )
            }
            Assembled::Truncated { blocks, .. } => (
                Message::Assistant {
                    blocks: blocks.clone(),
                    finish_reason: FinishReason::Length,
                    truncated: true,
                },
                FinishReason::Length,
                Vec::new(),
                blocks,
            ),
            Assembled::Invalid { error } => {
                return LoopOutcome::Failed {
                    reason: RunFailureReason::Provider(ProviderError::Protocol(format!(
                        "{error:?}"
                    ))),
                    messages: std::mem::take(produced),
                }
            }
        };

        if let Err(reason) = params.hooks.on_assistant_message(&assistant).await {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }

        produced.push(assistant);

        if let Err(reason) = params.hooks.on_turn_completed(turn, finish_reason).await {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }
        emit(params, seq, RealtimeEvent::TurnCompleted { finish_reason }).await;

        if calls.is_empty() {
            // The assistant reply stays in the chain when steering continues
            // the run, so the model sees its own prior answer.
            chain.push(ModelMessage::Assistant {
                blocks: assistant_blocks,
            });
            match drain_steer(params, seq, &mut chain).await {
                Err(reason) => {
                    return LoopOutcome::Failed {
                        reason,
                        messages: std::mem::take(produced),
                    }
                }
                Ok(items) if !items.is_empty() => continue,
                Ok(_) => {}
            }
            return LoopOutcome::Completed {
                messages: std::mem::take(produced),
            };
        }

        if let Err(reason) = params.hooks.on_tool_calls_planned(&calls).await {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }

        let turn_id = TurnId::generate();

        // Gate phase (sequential, before any execution): resolve each call to
        // either a finished payload (not executed) or an allowed prepared call.
        enum Gated {
            Finished(ToolResultPayload),
            Allowed(Arc<dyn Tool>, PreparedToolCall),
        }

        let mut gated: Vec<Gated> = Vec::with_capacity(calls.len());
        for (call_id, name, arguments) in calls {
            if params.cancel.is_cancelled() {
                gated.push(Gated::Finished(ToolResultPayload {
                    call_id,
                    is_error: true,
                    text: CANCELLED_BEFORE_START_TEXT.into(),
                }));
                continue;
            }
            let Some(tool) = params.tools.iter().find(|t| t.spec().name == name) else {
                gated.push(Gated::Finished(ToolResultPayload {
                    call_id,
                    is_error: true,
                    text: format!("unknown tool: {name}"),
                }));
                continue;
            };
            let context = ToolContext {
                session_id: params.session_id.clone(),
                run_id: params.run_id.clone(),
                turn_id: turn_id.clone(),
                call_id: call_id.clone(),
            };
            let prepared = match tool.prepare(arguments, &context).await {
                Ok(prepared) => prepared,
                Err(error) => {
                    gated.push(Gated::Finished(ToolResultPayload {
                        call_id,
                        is_error: true,
                        text: format!("prepare failed: {error}"),
                    }));
                    continue;
                }
            };
            let decision = tokio::select! {
                biased;
                _ = params.cancel.cancelled() => {
                    gated.push(Gated::Finished(ToolResultPayload {
                        call_id,
                        is_error: true,
                        text: CANCELLED_BEFORE_START_TEXT.into(),
                    }));
                    continue;
                }
                d = params.policy.evaluate(PolicyRequest {
                    call: prepared.clone(),
                    session_id: params.session_id.clone(),
                    run_id: params.run_id.clone(),
                    turn,
                }) => match d {
                    Ok(d) => d,
                    Err(e) => Decision::Deny {
                        reason: format!("policy error: {e}"),
                    },
                },
            };
            match decision {
                Decision::Allow => gated.push(Gated::Allowed(tool.clone(), prepared)),
                Decision::Deny { reason } => gated.push(Gated::Finished(ToolResultPayload {
                    call_id,
                    is_error: true,
                    text: format!("权限拒绝: {reason}"),
                })),
                Decision::Ask => {
                    let Some(handler) = params.approval.as_ref() else {
                        gated.push(Gated::Finished(ToolResultPayload {
                            call_id,
                            is_error: true,
                            text: "权限拒绝: 审批未启用".into(),
                        }));
                        continue;
                    };
                    let approval_decision = tokio::select! {
                        biased;
                        _ = params.cancel.cancelled() => ApprovalDecision::Denied {
                            reason: CANCELLED_BEFORE_START_TEXT.into(),
                        },
                        d = handler.wait(ApprovalRequest {
                            call_id: call_id.clone(),
                            name: name.clone(),
                            capabilities: prepared.capabilities.clone(),
                        }, params.cancel.clone()) => d,
                    };
                    match approval_decision {
                        ApprovalDecision::Approved => {
                            gated.push(Gated::Allowed(tool.clone(), prepared))
                        }
                        ApprovalDecision::Denied { reason } => {
                            gated.push(Gated::Finished(ToolResultPayload {
                                call_id,
                                is_error: true,
                                text: format!("权限拒绝: {reason}"),
                            }))
                        }
                    }
                }
            }
        }

        // Execution phase: parallel when every allowed call is parallel-safe
        // and there is more than one; sequential otherwise (spec §8.4).
        let mut slots: Vec<Option<ToolResultPayload>> = Vec::with_capacity(gated.len());
        let mut allowed: Vec<(Arc<dyn Tool>, PreparedToolCall)> = Vec::new();
        let mut allowed_indices: Vec<usize> = Vec::new();
        for (i, g) in gated.into_iter().enumerate() {
            match g {
                Gated::Finished(payload) => slots.push(Some(payload)),
                Gated::Allowed(tool, prepared) => {
                    allowed_indices.push(i);
                    allowed.push((tool, prepared));
                    slots.push(None);
                }
            }
        }

        if allowed.len() > 1
            && allowed
                .iter()
                .all(|(tool, _)| tool.spec().concurrency == Concurrency::ParallelSafe)
        {
            let futures = allowed.iter().map(|(tool, prepared)| {
                execute_prepared(params, seq, tool.clone(), prepared.clone())
            });
            let executed = join_all(futures).await;
            for (slot, payload) in allowed_indices.into_iter().zip(executed) {
                slots[slot] = Some(payload);
            }
        } else {
            for (i, (tool, prepared)) in allowed.into_iter().enumerate() {
                if params.cancel.is_cancelled() {
                    slots[allowed_indices[i]] = Some(ToolResultPayload {
                        call_id: prepared.call_id,
                        is_error: true,
                        text: CANCELLED_BEFORE_START_TEXT.into(),
                    });
                    continue;
                }
                slots[allowed_indices[i]] =
                    Some(execute_prepared(params, seq, tool, prepared).await);
            }
        }

        let results: Vec<ToolResultPayload> = slots
            .into_iter()
            .map(|slot| slot.expect("every slot filled by gate or execution phase"))
            .collect();

        if let Err(reason) = params.hooks.on_tool_results(&results).await {
            return LoopOutcome::Failed {
                reason,
                messages: std::mem::take(produced),
            };
        }

        chain.push(ModelMessage::Assistant {
            blocks: assistant_blocks,
        });
        chain.push(ModelMessage::ToolResults {
            results: results.clone(),
        });
        produced.push(Message::ToolResult { results });

        if params.cancel.is_cancelled() {
            return LoopOutcome::Cancelled {
                messages: std::mem::take(produced),
            };
        }

        match drain_steer(params, seq, &mut chain).await {
            Err(reason) => {
                return LoopOutcome::Failed {
                    reason,
                    messages: std::mem::take(produced),
                }
            }
            Ok(items) if !items.is_empty() => continue,
            Ok(_) => {}
        }
    }
}

/// Drains steer input at a safe point (§7): a single drain per call site. If
/// items were injected, they are appended as user messages and the caller
/// should start the next turn; an empty result means no steering input.
async fn drain_steer(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    chain: &mut Vec<ModelMessage>,
) -> Result<Vec<String>, RunFailureReason> {
    let Some(steer) = params.steer.as_ref() else {
        return Ok(Vec::new());
    };
    let items = steer.pending().await;
    if items.is_empty() {
        return Ok(Vec::new());
    }
    params.hooks.on_steer_applied(&items).await?;
    for item in &items {
        chain.push(ModelMessage::User {
            blocks: vec![ContentBlock::Text { text: item.clone() }],
        });
    }
    emit(
        params,
        seq,
        RealtimeEvent::SteerInjected {
            count: items.len() as u32,
        },
    )
    .await;
    Ok(items)
}

enum StreamOutcome {
    Assembled(Assembled),
    Cancelled,
    Failed(ProviderError),
}

async fn consume_stream(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    mut stream: ProviderStream,
) -> StreamOutcome {
    let mut assembler = ResponseAssembler::new();
    loop {
        let item = tokio::select! {
            biased;
            _ = params.cancel.cancelled() => return StreamOutcome::Cancelled,
            item = stream.next() => item,
        };
        match item {
            None => {
                return match assembler.finalize() {
                    Assembled::Invalid {
                        error: AssemblyError::EndedWithoutCompletion,
                    } => StreamOutcome::Failed(ProviderError::Protocol(
                        "stream ended without ResponseCompleted".into(),
                    )),
                    assembled => StreamOutcome::Assembled(assembled),
                };
            }
            Some(Ok(event)) => {
                if let Some(realtime) = to_realtime(&event) {
                    emit(params, seq, realtime).await;
                }
                if let Err(error) = assembler.push(event) {
                    return StreamOutcome::Failed(ProviderError::Protocol(format!("{error:?}")));
                }
            }
            Some(Err(error)) => match error {
                ProviderError::Cancelled => return StreamOutcome::Cancelled,
                other => return StreamOutcome::Failed(other),
            },
        }
    }
}

fn to_realtime(event: &ProviderEvent) -> Option<RealtimeEvent> {
    match event {
        ProviderEvent::TextDelta { block, text } => Some(RealtimeEvent::TextDelta {
            block: *block,
            text: text.clone(),
        }),
        ProviderEvent::ReasoningDelta { block, text } => Some(RealtimeEvent::ReasoningDelta {
            block: *block,
            text: text.clone(),
        }),
        ProviderEvent::ToolCallStarted { block, id, name } => {
            Some(RealtimeEvent::ToolCallStarted {
                block: *block,
                id: ToolCallId::from(id.clone()),
                name: name.clone(),
            })
        }
        ProviderEvent::UsageUpdated(usage) => Some(RealtimeEvent::UsageUpdated { usage: *usage }),
        _ => None,
    }
}

async fn execute_prepared(
    params: &LoopParams,
    seq: &Arc<AtomicU64>,
    tool: Arc<dyn Tool>,
    prepared: crate::tool::PreparedToolCall,
) -> ToolResultPayload {
    let call_id = prepared.call_id.clone();

    let (progress_tx, mut progress_rx) = mpsc::channel::<ToolProgress>(16);
    let exec = ToolExecutionContext {
        cancel: params.cancel.clone(),
        progress: progress_tx,
    };
    let tool = tool.clone();
    let join = tokio::spawn(async move { tool.execute(prepared, exec).await });

    let session_id = params.session_id.clone();
    let branch_id = params.branch_id.clone();
    let run_id = params.run_id.clone();
    let events = params.events.clone();
    let drainer_seq = seq.clone();
    let drainer_call_id = call_id.clone();
    let drainer = tokio::spawn(async move {
        while let Some(progress) = progress_rx.recv().await {
            let run_seq = drainer_seq.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = events
                .send(EventEnvelope {
                    session_id: session_id.clone(),
                    branch_id: branch_id.clone(),
                    run_id: Some(run_id.clone()),
                    revision: 0,
                    run_seq: Some(run_seq),
                    payload: RealtimeEvent::ToolProgress {
                        call_id: drainer_call_id.clone(),
                        message: progress.message,
                    },
                })
                .await;
        }
    });

    let mut join = std::pin::pin!(join);
    let result = tokio::select! {
        biased;
        _ = params.cancel.cancelled() => {
            match tokio::time::timeout(params.cancel_grace, &mut join).await {
                Ok(result) => result,
                Err(_elapsed) => Ok(Err(ToolError::Execution(
                    "工具可能已经执行,但未记录到结果,不得假定可以安全重试".into(),
                ))),
            }
        }
        result = &mut join => result,
    };
    // Bounded grace for progress flush: an uncooperative tool task holds the
    // progress sender, so the channel may never close and the drainer would
    // otherwise hang forever. At worst the drainer task leaks until the
    // process exits.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), drainer).await;
    match result {
        Ok(Ok(output)) => ToolResultPayload {
            call_id,
            is_error: output.is_error,
            text: output.text,
        },
        Ok(Err(error)) => ToolResultPayload {
            call_id,
            is_error: true,
            text: format!("tool error: {error}"),
        },
        Err(join_error) => ToolResultPayload {
            call_id,
            is_error: true,
            text: format!("tool task failed: {join_error}"),
        },
    }
}

async fn emit(params: &LoopParams, seq: &Arc<AtomicU64>, payload: RealtimeEvent) {
    let run_seq = seq.fetch_add(1, Ordering::SeqCst) + 1;
    let _ = params
        .events
        .send(EventEnvelope {
            session_id: params.session_id.clone(),
            branch_id: params.branch_id.clone(),
            run_id: Some(params.run_id.clone()),
            revision: 0,
            run_seq: Some(run_seq),
            payload,
        })
        .await;
}

async fn finish(params: &LoopParams, seq: &Arc<AtomicU64>, outcome: LoopOutcome) -> LoopOutcome {
    let terminal = match &outcome {
        LoopOutcome::Completed { .. } => RealtimeEvent::RunCompleted,
        LoopOutcome::Failed { reason, .. } => RealtimeEvent::RunFailed {
            reason: reason.clone(),
        },
        LoopOutcome::Cancelled { .. } => RealtimeEvent::RunCancelled,
    };
    emit(params, seq, terminal).await;
    outcome
}
