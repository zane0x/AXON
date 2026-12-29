import { readdirSync, readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../", import.meta.url));
const errors = [];

function lines(dir, limit = Infinity) {
  let count = 0;
  for (const entry of readdirSync(resolve(root, dir), { withFileTypes: true })) {
    const name = dir + "/" + entry.name;
    if (entry.isDirectory()) {
      count += lines(name, limit);
      continue;
    }
    if (!entry.isFile()) {
      errors.push(name + " must be a regular file");
      continue;
    }
    const text = readFileSync(resolve(root, name), "utf8");
    const n = text ? text.split(/\r\n?|\n/).length - Number(/[\r\n]$/.test(text)) : 0;
    if (n > limit) errors.push(`${name} has ${n} lines, limit ${limit}`);
    count += n;
  }
  return count;
}

const core = lines("src", 500);
const tests = lines("test");
console.log(`AXON budget · src ${core}/5000 · test ${tests}/${core} · 500 per source file`);
if (core > 5000) errors.push("src exceeds 5000 lines");
if (tests > core) errors.push("test exceeds src");
if (errors.length) {
  console.error(errors.join("\n"));
  process.exitCode = 1;
}
