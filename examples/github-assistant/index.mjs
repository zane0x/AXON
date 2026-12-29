import { cli } from "axon";
import { thread, tools, watch } from "./github.mjs";

await cli(thread, tools, watch);
