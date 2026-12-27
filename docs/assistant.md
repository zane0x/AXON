# A private read-only assistant in two processes

With the built AXON package installed as `axon`, run the same assistant against
a library catalog and a revision index. The example needs Node 22, local files
and loopback networking. It creates synthetic data and an ephemeral connection
token. No account or model is required.

```sh
node node_modules/axon/examples/run-assistant.mjs
```

From a checkout, run `pnpm build` and then `node examples/run-assistant.mjs`.

Add `--overview` to see the reader ask **What needs me?** in both domains.
The [private overview](day.md) distinguishes the question from a held result.
It also shows the failed verification after a Worker reads the wrong snapshot.
The driver checks this through the reader's inbox without an administrative API.

1. Say hello and ask for books. The conversation asks for a topic before
   delegation. The Worker reads the catalog and asks which branch.
2. Ask how many books are in the catalog. AXON verifies **4** while the
   first request waits. A busy reader gets no result notification yet.
3. Replace both processes. Answer **East**, then add **Print only** while
   the answer is in flight. The Router verifies **Rivers** against its own
   catalog. On becoming available, the reader gets both results in one digest.
4. Select the list and ask **How many match?** The new verified answer is **1**.
   The same steps for Atlas, release v2 and reviewed revisions yield
   **a14, a16**, then **2**. A guest, a stale answer and a Worker with the
   wrong data cannot produce a successful delivery.

## What to write

Start with the two entry points. Both use `axon/sdk` and strict checked JS.
The Router loads the [host](../examples/assistant-host.mjs) with
`axon router start --super-agent`. A separate process connects the
[Worker](../examples/assistant-worker.mjs). Keep the domain name, execution
revision, continuation revision and memory settings matched. Rotate revisions
when the vocabulary, provider contract or checkpoint meaning changes.

| Application code | Catalog | Revision index |
| --- | --- | --- |
| [Vocabulary and strict Zod schema](../examples/assistant-domains.mjs) | Topic, branch, title, print | Project, release, ref, reviewed |
| [Structured provider](../examples/assistant-provider.mjs) | Filter titles | Filter revision refs |
| [Router verifier and successor approval](../examples/assistant-verify.mjs) | Recompute titles or count | Recompute refs or count |
| [Private transport and policy](../examples/assistant-transport.mjs) | Same live checks and sender | Same live checks and sender |

The [driver](../examples/run-assistant.mjs) owns fixtures, IPC test controls,
process replacement and assertions. Replace IPC with an authenticated source.
Keep channel credentials, principal identity and trusted verification data at
the Router. The Worker needs its connection token and a public snapshot.
Do not trust fields in user text to identify a principal, a room or a button.

## Twelve callback positions

| Boundary | Required callbacks |
| --- | --- |
| Host and transport (6) | `source.start`, `readPolicy`, `isMember`, `deliver`, `attention.decide`, `conversation.propose` |
| Trusted domain (2) | `verify`, `successor.approve` |
| Worker (4) | `planner`, `authorize`, `propose`, `tool.parseResult` |

The general single-tool path uses 20 callback positions, or 22 with attention.
Both counts exclude the optional withdrawal classifier. Sharing the private
destination and sender removes four registrations. One immutable tool removes
six more. The count includes the result parser and both proposal providers.
Transport event handlers and provider internals implement those callbacks.

- Spread `privateAgentDelivery` into a **single-source** host when membership
  is also the live destination check for all replies. The sender must check
  the destination at send time and report an uncertain effect as `unknown`.
  Keep each `selectDigestItem` pair in authenticated button metadata. Use
  [separate hooks](super-agent.md#choose-which-results-interrupt) for different
  permissions, senders or receipt reconciliation. Multi-source hosts reject
  attention at startup.
- Spread `defineAgentSnapshotReader` into the Worker only when every
  authorized job may see the **entire** public value (at most 4096 bytes).
  Its single tool takes exactly `{}`. Supply a synchronous lossless parser.
  The reader checks a single cited read, allows up to three provider turns
  and binds recovery to the snapshot. A citation cannot establish correctness.
  Keep the independent verifier. Use `defineAgentReader` for live resources,
  per-row restrictions, custom proof rendering or extra tools.
- Both helpers require plain settings with exactly their declared fields.
  Missing or extra options fail closed. AXON keeps admission, history,
  corrections, question recovery, receipts and replay in the existing Router.
  No application work map is needed.
