# canary workflow.reset investigation (2026-12-02)

Branch: canary-fix-reset (from canary-suite c4c3cd01a). No Rust code change; no CI run dispatched.

## Finding (static analysis, not yet confirmed by a run)
- go/canary/reset.go: the parent only reaches ResetWorkflowExecution after two signal hops that cross workflows:
  parent -> child SignalChildWorkflow(signalBeforeReset), then child -> parent SignalExternalWorkflow(signalToTrigger).
  Reset (triggerResetActivity) is not reached until both are delivered.
- Rust run evidence (memory/evidence/canary-20261202): workflow.signal 21 FAILED, workflow.signal.external TERMINATED,
  workflow.reset 11 TIMED_OUT, reset.base 11 TERMINATED (by parent close). Server log /tmp/rust-server-46840299735.log contains
  zero reset/ResetWorkflowExecution lines, i.e. ResetWorkflowExecution was never called. So the failure is upstream of reset.
- Rust reset code (engine/reset_workflow_execution.rs, wiring/assembly/engine_resetter.rs) is a structural port of Go
  and has unit tests; no reset-specific defect was found by reading it, but it is unexercised by the canary until signals work.

## Status
Blocked by the signal-delivery bug (SignalExecution transfer task / SignalWorkflowExecution to history), owned by canary-fix-signal.
Next step once signal fix lands: rebase canary-fix-reset on it, run canary, and check for reset-specific failures
(reapply signals, new run creation, terminate current).
