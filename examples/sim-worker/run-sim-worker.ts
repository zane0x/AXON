import { runSimulatedWorkerCli } from "../../src/cli/sim-worker.js";
export { runSimulatedWorkerCli };

const isMain =
  process.argv[1] &&
  import.meta.url.endsWith(process.argv[1].replace(/\\/g, "/"));
if (isMain) {
  runSimulatedWorkerCli(process.argv.slice(2)).catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
