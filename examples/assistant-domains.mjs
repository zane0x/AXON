import { z } from "zod";

// Only public vocabulary and result schemas cross the process boundary.
const word = z.string().min(1).max(64);
const catalog = {
  name: "catalog", revision: "catalog-v1", description: "Read the public library catalog",
  request: "Find books.", clarify: "Which topic?", question: "Which branch?",
  groups: ["Nature", "Art"], places: ["East", "West"], correction: "Print only.",
  overview: "How many books are in the catalog?",
  schema: z.array(z.object({ title: word, topic: word, branch: word, print: z.boolean() }).strict()),
};
const revisions = {
  name: "revisions", revision: "revisions-v1", description: "Read the public revision index",
  request: "List revisions.", clarify: "Which project?", question: "Which release?",
  groups: ["Atlas", "Beacon"], places: ["v2", "v1"], correction: "Reviewed only.",
  overview: "How many revisions are indexed?",
  schema: z.array(z.object({ ref: word, project: word, release: word, reviewed: z.boolean() }).strict()),
};

/** @param {string | undefined} name */
export function domainFor(name) {
  if (name === "catalog") return catalog;
  if (name === "revisions") return revisions;
  throw Error("Choose catalog or revisions");
}
