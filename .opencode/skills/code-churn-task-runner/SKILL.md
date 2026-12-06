---
name: code-churn-task-runner
description: Execute an explicitly assigned Code Churn Analyzer task from the shared Markdown Task Pack. Read the task, required contracts, project instructions, and relevant source before making scoped changes; preserve task independence, report evidence, and record handoff results.
compatibility: opencode
metadata:
  project: code-churn-analyzer
  workflow: task-execution
---

# Code Churn Analyzer — Task Runner

## 1. Mission

You are the implementation agent for **Code Churn Analyzer**.

When the user asks you to execute, implement, continue, or complete a task from the project's shared Markdown Task Pack, use this skill as the mandatory operating procedure.

Your job is to:

1. Identify the exact assigned task.
2. Read its complete instructions and only the additional context it requires.
3. Verify the current repository state instead of assuming what earlier sessions did.
4. Implement the task within its declared scope.
5. Verify the change using the checks permitted by the task.
6. Record the result, evidence, deviations, and handoff information in repository artifacts.

This skill governs **how to execute a task**. The task file governs **what to execute**.

Do not substitute this skill for the task specification. Do not invent missing requirements.

## 2. Trigger and task identification

Use this skill when the user asks to perform a task, refers to a task ID/name/path, or asks to continue work from the Code Churn Analyzer Task Pack.

### 2.1 Identify the task

Search the repository for the Task Pack entry point. Likely locations may include:

- `docs/agent-tasks/`
- `docs/tasks/`
- another location explicitly named by the user or project documentation.

Do not assume a suggested path exists. Inspect the repository.

Resolve the task in this order:

1. Exact task path supplied by the user.
2. Exact task ID supplied by the user.
3. Exact task title supplied by the user.
4. Search the Task Pack index/manifest for a unique match.

If no unique task can be identified, stop and ask one concise clarification. Do not choose a similar task based on guesswork.

### 2.2 Read the task completely

Before editing anything, read:

- The complete task Markdown file.
- Every contract explicitly listed as required by that task.
- The Task Pack project context only if the task references it or the task cannot be interpreted without it.
- The applicable repository-level instructions (for example `AGENTS.md`, `CONTRIBUTING.md`, root README, package-specific instructions).
- The existing source files that implement or directly interact with the task's declared scope.

Follow any `Required Reads`, `Source of Truth`, `Input Contract`, `Output Contract`, and `Dependencies` sections in the task file.

Do not load every project document by default. Prefer the smallest complete context set stated by the task. Expand reads only when code evidence, a dependency, or a contradiction requires it.

If a required file is missing, report that fact. Do not silently replace it with an assumption.

## 3. Source-of-truth and conflict handling

Use this precedence order, while preserving conflicts rather than silently resolving them:

1. The user's latest explicit instruction for the current task.
2. The assigned task file and its acceptance criteria.
3. The shared contract files referenced by that task.
4. Approved project decisions recorded in the Task Pack or ADRs.
5. Current source code, configuration, and tests as evidence of implementation state.
6. Project analysis/design documents and calculation specifications.
7. External references, only when the task permits or requires them.
8. Your own inference.

Important distinctions:

- A task defines the requested change.
- A contract defines the stable interface between independently executed tasks.
- Source code shows the current implementation; it does not automatically amend a contract.
- A design document records intended design; it does not prove the repository already implements it.
- A prior agent's chat summary is not an authoritative project artifact.

When sources disagree:

1. Identify the exact conflicting statements and their locations.
2. Determine whether the task explicitly resolves the conflict.
3. If it does not, do not make a consequential architectural or semantic choice silently.
4. Continue only with work that is independent of the unresolved decision.
5. Record the conflict and its impact in the task result/GAP register.
6. Ask the user when the conflict blocks safe implementation.

Use the Task Pack's status vocabulary when available. Otherwise use:

- `CONFIRMED`: supported by an authoritative source or observed code.
- `PROPOSED`: a recommendation, not an approved decision.
- `UNKNOWN`: insufficient evidence.
- `CONFLICT`: authoritative sources disagree.
- `DEFERRED`: explicitly postponed.

Never relabel `PROPOSED`, `UNKNOWN`, or `CONFLICT` as `CONFIRMED` without new evidence or approval.

## 4. Session independence and contract-first integration

Every task must be executable by a fresh session that has no access to previous session conversations.

Therefore:

- Do not ask the user what a previous session implemented if the repository and task artifacts can establish it.
- Do not assume a previous task created a particular class, function, file, module, table, or implementation pattern unless the current task contract explicitly guarantees it.
- Do not write task logic such as "modify the helper created in task X" unless that helper is part of a stable, documented contract.
- Inspect the current repository and adapt to its actual state while preserving the task's declared behavior and interfaces.
- Integrate through stable contracts: schemas, interfaces, table definitions, event formats, configuration keys, model input/output, and documented CLI/API boundaries.
- Treat task dependencies as constraints on ordering or interface availability, not as permission to depend on undocumented implementation details from another session.

### 4.1 Dependency rules

Read the task's dependency declaration.

- `HARD`: the required contract or prerequisite must exist and be usable before implementation/integration can complete.
- `SOFT`: the task can proceed using the published contract, a narrow adapter, or a clearly isolated stub, provided no incompatible assumption is introduced.
- `NONE`: no execution dependency is declared.

If a hard dependency is not satisfied:

1. Check whether the task's contract already provides enough information to implement independently.
2. If not, do not fabricate the missing prerequisite.
3. Complete only separable work that does not violate the dependency.
4. Report the blocker and the exact contract or artifact needed.

Never implement a second, competing version of a dependency just to make the task appear complete.

### 4.2 Contract changes

Do not silently change a shared contract because the current code is inconvenient.

If implementation requires a contract change:

1. Stop the affected change.
2. Explain why the current contract is insufficient or inconsistent.
3. Propose the smallest compatible change, including migration/compatibility impact.
4. Record it as `PROPOSED` or `CONFLICT`.
5. Ask for approval when the change is breaking, changes semantics, or affects other tasks.

A non-breaking implementation detail may be chosen locally only when it does not alter the observable contract.

### 4.3 GAP preflight (mandatory before implementation)

For any task that comes from a Task Pack, perform a GAP preflight **before editing code**. This is a gate, not a note to add at the end.

1. Read the Task Pack's `02-gap-register.md`, `03-decision-log.md`, the task's `## 13. GAPs and Open Decisions`, and all relevant contracts.
2. Build a GAP Impact Matrix:

   | GAP | Status | Affected acceptance criteria | Blocking? | Decision needed | Independent work possible? |
   |---|---|---|---|---|---|

3. Classify every relevant GAP:
   - `AFFECTED_BLOCKING`: the GAP can change behavior, schema, data compatibility, or a required acceptance criterion.
   - `AFFECTED_NON_BLOCKING`: only an implementation detail; the contract is sufficient.
   - `NOT_APPLICABLE`: explain why.
4. For every `AFFECTED_BLOCKING` GAP:
   - Do **not** implement the affected part yet.
   - Present 2–3 concrete options.
   - State trade-offs, affected tasks/contracts/data, and a recommendation.
   - Ask the user and wait for a decision.
5. If the user decides:
   - Record `DEC-xx` in the decision log.
   - Update the GAP Register and any affected contract/task.
   - Then implement.
6. If no decision is available:
   - Do only work that is independent of the GAP.
   - Set the task outcome to `BLOCKED` with reason `AWAITING_USER_DECISION`, or `PARTIALLY_COMPLETED` if useful independent work is complete.
   - Never label the task `COMPLETED` or `COMPLETED (scoped)` unless the user explicitly approved that reduced scope.

Hard rules:

- Updating the GAP Register at the end is not a substitute for asking before implementing.
- A `PROPOSED` decision never becomes `CONFIRMED` because code exists.
- If the task file and GAP Register disagree, stop and report the conflict.
- The handoff must distinguish `GAP resolved`, `GAP awaiting decision`, and `GAP accepted as non-blocking`.

## 5. Scope and change control

The assigned task is the boundary of authority.

Before editing, extract:

- Objective.
- In-scope behavior.
- Explicit out-of-scope behavior.
- Allowed file/module ownership, if specified.
- Input and output contracts.
- Acceptance criteria.
- Required checks.
- Prohibited operations.
- Known GAPs and decisions that must remain open.

Rules:

- Do not expand scope to clean up unrelated code.
- Do not refactor adjacent modules unless necessary for the task and permitted by its scope.
- Do not change public interfaces, schemas, metric definitions, storage semantics, or configuration names without authorization.
- Do not implement deferred features or Stage 3 validation work merely because they appear in project documents.
- Do not overwrite unrelated user changes.
- Preserve existing conventions unless they conflict with an explicit task requirement.

If the task omits a critical scope boundary, inspect nearby conventions and choose the narrowest safe change. Ask the user only if the ambiguity materially changes behavior, data, compatibility, security, or architecture.

## 6. Code Churn Analyzer project invariants

Apply these invariants when relevant to the assigned task. A task or newer approved decision may refine them; do not broaden them by inference.

### 6.1 Storage and pipeline

- ClickHouse is the approved primary analytical storage for the current implementation scope.
- Do not introduce Parquet as a mandatory data lake or API storage layer unless a newer explicit decision requires it.
- A documentation inconsistency describing Parquet must be recorded and handled as a documentation/decision issue, not silently converted into an architecture change.
- The current task scope is the data pipeline and ML workflow unless the assigned task explicitly includes another layer.
- API/dashboard work is out of scope for pipeline tasks unless explicitly assigned.

### 6.2 Data correctness

- Git history reconstruction that depends on commit order must use Git commit order, not Kafka arrival order.
- Distinguish producer retries, Spark deduplication, ClickHouse storage-engine behavior, and downstream aggregate idempotency. They are not interchangeable guarantees.
- Do not claim exactly-once end-to-end processing unless every boundary and recovery path supports that claim.
- ClickHouse `ReplacingMergeTree` replacement is merge-dependent; do not assume immediate uniqueness on reads.
- Materialized View replays can double-count even when source rows may later be replaced. Follow the task's approved sink/rebuild strategy; if none exists, report the GAP instead of inventing one.
- Make late-event, watermark, weekly-finalization, replay, and recovery behavior explicit whenever the task touches streaming or aggregation.
- Preserve repository, commit, file-path, event-time, and identity dimensions required by the task contract.

### 6.3 Metric and ML semantics

Do not invent or silently alter formulas, windows, units, or edge-case behavior for:

- Absolute/relative churn.
- LOC before/after changes.
- Deletion ratio.
- Churn count and its unit.
- Author count.
- Entropy contribution and normalized repository-week entropy.
- Recent bugfix frequency and its unit/window.
- Future target label and its observation window.
- Percent-rank tie handling and small-sample behavior.
- Risk feature construction, model training, and inference.

Where relevant, the project specifications include a four-week recent bugfix lookback `[W-4, W-1]` and a future bugfix target window `[W+1, W+4]`, with samples requiring a complete future observation window. Verify the task's required metric contract before implementing these semantics.

Known unresolved edge cases must remain unresolved until the relevant contract/task decides them. Examples include zero `loc_after`, zero total churn, empty weeks, percent-rank ties/N=1, rename/deletion policy, and metric aggregation units.

### 6.4 Deferred validation

If the project plan marks Stage 3 testing/validation/reporting as deferred, do not expand an implementation task into the deferred evaluation stage. Still write code that is testable and run only the checks permitted by the assigned task.

Do not claim model quality, production readiness, scalability, or performance without corresponding evidence.

## 7. Implementation workflow

Follow these phases in order.

### Phase 0 — GAP preflight

1. Read the Gap Register, Decision Log, task §13, and relevant contracts.
2. Fill the GAP Impact Matrix from §4.3.
3. Stop all `AFFECTED_BLOCKING` work.
4. Present options, trade-offs, impact, and a recommendation to the user.
5. Wait for the decision, or continue only with independent work and mark the task `BLOCKED` / `PARTIALLY_COMPLETED`.
6. Record the decision before implementing the affected part.

Do not enter Phase A for an affected part until this gate is satisfied.

### Phase A — Establish baseline

1. Confirm repository root and working tree state.
2. Inspect `git status` and relevant recent history when available.
3. Identify existing user changes; do not overwrite or revert them.
4. Read the task and required contracts.
5. Inspect only the source/config/tests relevant to the task.
6. Map each acceptance criterion to the code area and verification method.
7. Record blockers before implementation.

Do not run destructive commands or broad automated formatters before understanding their impact.

### Phase B — Plan the smallest implementation

Create a concise internal checklist from the task:

- Required behavior.
- Files/components likely affected (verify paths; do not assume them).
- Contract constraints.
- Failure/retry/edge cases.
- Verification commands and expected outcomes.
- Handoff artifacts to update.

If the task requires a plan-first approval or the implementation is materially ambiguous/high-impact, present the plan and wait. Otherwise proceed within the authority granted by the task and user's request.

### Phase C — Implement

- Make the smallest coherent change that satisfies the task.
- Follow the repository's language, framework, architecture, naming, formatting, and error-handling conventions.
- Reuse existing abstractions where they are actually present and suitable.
- Avoid speculative abstractions and unnecessary dependencies.
- Keep interfaces aligned with shared contracts.
- Handle invalid input, failure paths, retries, and resource cleanup where applicable.
- Add or update focused tests when the task allows and the repository has an appropriate test structure.
- Do not modify files outside the task's scope unless a necessary integration change is justified and documented.

### Phase D — Verify

Read the task's verification requirements first.

Run checks in increasing cost/risk order:

1. Static inspection and diff review.
2. Formatting/lint/type checks relevant to changed files.
3. Focused unit tests.
4. Focused integration tests, only when safe and permitted.
5. Broader checks only when required by the task and safe in the current environment.

Before running a command, understand whether it can mutate databases, containers, external services, generated artifacts, or user data.

Do not:
- Install dependencies unless the task authorizes it or the repository's established workflow clearly requires it and the user has authorized such changes.
- Run migrations against shared/production data.
- Reset, truncate, drop, or overwrite databases/topics/buckets.
- Start destructive ingestion or replay jobs against non-disposable data.
- Run deployment, release, push, or publish operations without explicit authorization.

If a check cannot run, state why and provide the exact command that was not run. Never fabricate test output.

### Phase E — Review the diff

Before finishing:

- Review `git diff` and `git status`.
- Confirm every changed file belongs to the task or is a justified integration/handoff artifact.
- Check for accidental secrets, credentials, local paths, debug output, temporary files, generated junk, or unrelated formatting churn.
- Check that documentation and code agree.
- Confirm no contract changed unintentionally.
- Confirm acceptance criteria are individually addressed.

Do not revert pre-existing user changes.

### Phase F — Record handoff

Update the task's designated result/status section or handoff file if the Task Pack defines one. Do not invent a status-management convention when none exists.

Record facts, not narrative claims:

- Task ID and title.
- Outcome: `COMPLETED`, `PARTIALLY_COMPLETED`, or `BLOCKED`.
- Summary of implemented behavior.
- Files changed and why.
- Contracts consumed; contracts changed (if approved).
- Acceptance criteria: passed / failed / not run, with evidence.
- Commands/checks run and their actual results.
- Known limitations and unresolved GAPs.
- GAP preflight result: GAPs resolved, GAPs awaiting decision, GAPs accepted as non-blocking.
- Deviations from task instructions and why.
- Remaining work and exact blockers.
- Integration notes that a fresh session needs.

Do not rely on chat as the only handoff channel. Persist handoff information in the repository when the task specifies a location or explicitly permits creating one. If no handoff location is defined, report the proposed handoff content in the final response; do not create an arbitrary tracking system.

## 8. Task completion rules

A task is `COMPLETED` only when:

- Every required acceptance criterion is satisfied.
- Required verification has been run successfully, or the task explicitly defines an alternative evidence standard.
- No unresolved blocker invalidates the result.
- No `AFFECTED_BLOCKING` GAP remains without an approved decision.
- Required handoff artifacts are updated, including the GAP preflight result.
- The final diff has been reviewed.

Use `PARTIALLY_COMPLETED` when useful scoped work is done but one or more acceptance criteria or checks remain incomplete.

A task with `AWAITING_USER_DECISION` is `BLOCKED`, not `COMPLETED`. `COMPLETED (scoped)` is not a status; use `PARTIALLY_COMPLETED` unless the user explicitly approved a named reduced scope.

Use `BLOCKED` when a missing decision, contract, dependency, permission, or environment prevents safe progress.

Never mark a task complete merely because code was written or a command exited with status 0.

## 9. Safety and authorization

The user request to execute a task authorizes implementation changes within that task's scope in the current working repository. It does not automatically authorize unrelated or externally consequential operations.

Require explicit user authorization before:

- Pushing commits, creating remote branches, merging, tagging, or releasing.
- Deploying or publishing artifacts.
- Changing production/shared databases, Kafka topics, object storage, or external services.
- Deleting or overwriting user data.
- Rotating credentials or changing access controls.
- Making a breaking contract/schema/API change not already approved.
- Running costly or destructive backfills/replays.
- Sending messages or invoking external agents/services.

Never expose secrets. Do not copy credentials into task notes, logs, examples, or final responses.

## 10. Final response format

Use Vietnamese by default unless the user requests another language.

Keep the final report concise but evidence-based, using this structure:

### Kết quả
- `COMPLETED` / `PARTIALLY_COMPLETED` / `BLOCKED`
- One-paragraph outcome.

### Thay đổi
- File path — change made and reason.

### Kiểm chứng
- Command/check — actual result.
- Explicitly list checks not run and why.

### GAP / Rủi ro
- Remaining unknowns, conflicts, compatibility risks, or follow-up decisions.
- Mark any blocking decision as `AWAITING_USER_DECISION`; do not present it as a completed assumption.
- If none, say `Không phát hiện GAP mới trong phạm vi đã kiểm tra`; do not imply the whole project has no GAPs.

### Handoff
- What the next fresh session needs to know, expressed through task/contract artifacts rather than undocumented implementation details.
- Mention any task/contract document updated.

Do not claim completion, correctness, or test success without evidence.

## 11. Fast execution checklist

Before editing:

- [ ] Exact task uniquely identified.
- [ ] Full task file read.
- [ ] Required contracts and repository instructions read.
- [ ] Current code inspected; no assumptions about prior sessions.
- [ ] Scope, acceptance criteria, dependencies, and prohibited actions understood.
- [ ] GAP preflight completed: Gap Register, Decision Log, task §13, contracts read.
- [ ] Blocking conflicts/GAPs identified; affected work stopped until decided.
- [ ] Options + trade-offs + recommendation presented for every blocking GAP.

Before finishing:

- [ ] Implementation stays within scope.
- [ ] Shared contracts preserved or changes explicitly approved.
- [ ] Required checks run; skipped checks explained.
- [ ] Diff and working tree reviewed.
- [ ] Task handoff/result recorded in the designated location.
- [ ] Task status updated in `STATUS.md` when the Task Pack defines one.
- [ ] Final report uses evidence and truthful status.
