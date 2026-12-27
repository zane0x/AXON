import { approve, verify } from "./assistant-verify.mjs";
import { defineSuperAgentHost, privateAgentDelivery } from "axon/sdk";
import { domainFor } from "./assistant-domains.mjs";
import { source, isMember, readPolicy, deliver, decide } from "./assistant-transport.mjs";

const domain = domainFor(process.env.ASSISTANT_DOMAIN);
const { name, revision, request, overview } = domain;
export default defineSuperAgentHost({
  name, source, readPolicy, ownership: "router", memory: {}, overview: true, execution: { revision, continuation: revision },
  ...privateAgentDelivery({
    ttlMs: 600_000, isMember, deliver,
    attention: { windowMs: 0, maxChars: 450, decide },
    conversation: {
      name: revision, replies: { hello: "Hello! " + domain.description + "." }, questions: { group: domain.clarify },
      propose({ text, clarification }) {
        if (!clarification && text === "What needs me?") return { kind: "overview" };
        if (!clarification && text === request) return { kind: "clarify", key: "group" };
        if (clarification?.request === request && domain.groups.includes(text))
          return { kind: "delegate", scope: name, summary: request };
        if (!clarification && text === overview) return { kind: "delegate", scope: name, summary: overview };
        return { kind: "reply", key: "hello" };
      },
    },
  }),
  successor: { approve }, verify,
});
