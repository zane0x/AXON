# AXON v0.3 Engineering Constitution

AXON is an MIT-licensed, plugin-based **Multi-Runtime 24h Super Work Harness**.
It does NOT build an LLM agent loop from scratch. Instead, it wraps existing strong Agent Runtimes (Pi, Codex CLI, Claude Code, or custom remote adapters) with an always-on event backbone, out-of-window memory, one-level delegation, two-step verification, and tool-level safety gates.

## Hard Rules (Violating any rule requires immediate stop & revert)
1. **Zero Custom Agent Loop**: Always delegate reasoning, multi-turn conversation, and tool use to real Agent Runtimes via `RuntimeAdapter`. NEVER restrict an LLM to rigid JSON-fill templates or host-concatenated reply strings.
2. **Deterministic Guardrails Only at Human/Tool Boundaries**: Deterministic code enforces only 4 things — attention gating (`L0_SILENT` / `L1_DIGEST` / `L2_INTERRUPT` ≤ 450 chars, user-input priority), verbatim user-instruction injection into workers, zero-token pre-checks before verification, and tool-level access gates (`read` / `write` with human confirmation / `forbidden`).
3. **Strict Size Budget**: Core `src/` MUST stay ≤ 5,000 lines total and ≤ 500 lines per file. Test lines MUST stay ≤ 1.0x core `src/` lines. Never submit `defaultEnabled: false` dead modules.
4. **Dogfood or It Didn't Happen**: Pure mock unit tests are NOT completion proof. The maintainer runs the real LLM and GitHub workflow in `examples/github-assistant/` locally. Report local acceptance separately from the cloud build and tag.
5. **Physical Read-Only Sandboxing**: Manager and Verifier roles MUST use the underlying runtime's native read-only sandbox/tool allowlist, never prompt-only promises.
6. **No Scope Creep & 2-Round Circuit Breaker**: Build only the active milestone. If the same issue fails twice in real runs, stop and ask the user with 2 options. Report progress in ≤ 8 plain lines.

## M1 delivery rules

1. Work directly on `main`. Keep `backup/v0.2-archive` and `v0.2-legacy-archive` intact. Push commits and new tags directly, without PRs or force updates. Report branch protection blocks to the maintainer.
2. Before every main push, run `npm test` and `node scripts/check-budget.mjs` on the exact tree. Both must pass. Keep the budget check in the test script.
3. Pi is the only M1 runtime. Preserve configurable binary, args and env, a private agent directory, and an explicit per-role MCP allowlist. Defer other runtimes to later phases.
4. A write must persist a proposal, dispatch a notification, return `{ status: "pending_gate", gateId, summary }` immediately and end the turn. Only the trusted human channel may approve execution. Never wait for approval in MCP.
5. Keep personal keys off cloud machines. The local example uses `LLM_API_KEY` and `GITHUB_TOKEN`. Accept redacted reports of up to 25 lines directly in the session. Do not open issues, send messages back to other sessions, or poll. Report the commit, tag and changes here.
6. Keep `src/types.ts` verbatim. Derive internal helper types elsewhere. Change the public contract only on explicit maintainer instruction.
