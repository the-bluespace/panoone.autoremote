import { runPlugin } from "../../sdk/node/src/index.mjs";
import { transfer } from "./transfer.mjs";

runPlugin({ methods: { "storage.transfer": transfer } });
