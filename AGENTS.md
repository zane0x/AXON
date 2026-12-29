# AXON v0.3 Engineering Constitution

AXON is an MIT-licensed, plugin-based **Multi-Runtime 24h Super Work Harness**.
It does NOT build an LLM agent loop from scratch. Instead, it wraps existing strong Agent Runtimes (Pi, Codex CLI, Claude Code, or custom remote adapters) with an always-on event backbone, out-of-window memory, one-level delegation, two-step verification, and tool-level safety gates.

## Hard Rules (Violating any rule requires immediate stop & revert)
1. **Zero Custom Agent Loop**: Always delegate reasoning, multi-turn conversation, and tool use to real Agent Runtimes via `RuntimeAdapter`. NEVER restrict an LLM to rigid JSON-fill templates or host-concatenated reply strings.
2. **Deterministic Guardrails Only at Human/Tool Boundaries**: Deterministic code enforces only 4 things — attention gating (`L0_SILENT` / `L1_DIGEST` / `L2_INTERRUPT` ≤ 450 chars, user-input priority), verbatim user-instruction injection into workers, zero-token pre-checks before verification, and tool-level access gates (`read` / `write` with human confirmation / `forbidden`).
3. **Strict Size Budget**: Core `src/` MUST stay ≤ 5,000 lines total and ≤ 500 lines per file. Test lines MUST stay ≤ 1.0x core `src/` lines. Never submit `defaultEnabled: false` dead modules.
4. **Dogfood or It Didn't Happen**: Pure mock unit tests are NOT completion proof. Every release MUST include a real end-to-end run against a real LLM API and real GitHub/CLI workflow (`examples/github-assistant/`).
5. **Physical Read-Only Sandboxing**: Manager and Verifier roles MUST use the underlying runtime's native read-only sandbox/tool allowlist, never prompt-only promises.
6. **No Scope Creep & 2-Round Circuit Breaker**: Build only the active milestone. If the same issue fails twice in real runs, stop and ask the user with 2 options. Report progress in ≤ 12 plain lines.
