// Measures how many runs a second pi-durable finishes when each storage call takes a while.
// crates/attnx-sqlite/examples/throughput.rs measures attnx with the same run.
//
//   node throughput.mjs [milliseconds per call] [conversations] [runs in each]
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai";
import { createRegistry, defineDoc, defineExtension, defineTask, Harness } from "@earendil-works/pi-durable";
import { MemoryStorage } from "@earendil-works/pi-durable/storage/memory";

const [latency = 4, conversations = 32, runs = 20] = process.argv.slice(2).map(Number);

let calls = 0;
let commits = 0;
class SlowStorage extends MemoryStorage {
  async commit(batches, receive, context) {
    calls++;
    commits += batches.length;
    if (latency > 0) await new Promise((resolve) => setTimeout(resolve, latency));
    return super.commit(batches, receive, context);
  }
}

const Live = defineDoc({
  kind: "live", version: 1, scope: "conversation", history: "latest", fork: "initial",
  initial: () => ({ step: 0 }), checkpointWhen: (_, info) => info.deltas >= 100,
});
const done = { status: "terminal", outcome: { status: "completed", result: null } };
const message = (text) => ({ kind: "message", data: { text } });
const Tool = defineTask({
  name: "tool", version: 1, initial: () => ({ phase: "call" }),
  phases: {
    call: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        await tx.appendEntry(task.conversationId, message("tool result"));
        return done;
      }, context);
    },
  },
  abort: async () => {},
});
// Asks a model, calls a tool, and answers.
const Turn = defineTask({
  name: "turn", version: 1, initial: () => ({ phase: "ask" }),
  phases: {
    ask: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        (await tx.doc(Live, task.conversationId)).step += 1;
        return { status: "running", checkpoint: { phase: "call" } };
      }, context);
    },
    call: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        const tool = await tx.createTask(Tool, null, { ownership: { kind: "task", taskId: task.id } });
        await tx.appendEntry(task.conversationId, message("tool call"));
        return { status: "waiting", checkpoint: { phase: "answer" }, on: [tool], policy: "allSettled" };
      }, context);
    },
    answer: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        (await tx.doc(Live, task.conversationId)).step += 1;
        return { status: "running", checkpoint: { phase: "end" } };
      }, context);
    },
    end: async (task, runtime, context) => {
      await runtime.commit(async (tx) => {
        await tx.appendEntry(task.conversationId, message("answer"));
        return done;
      }, context);
    },
  },
  abort: async () => {},
});

const registry = createRegistry();
registry.install(defineExtension({ name: "bench", tasks: [Turn, Tool] }));
const harness = await Harness.open(new SlowStorage(), { models: createModels(), registry }, context);
await harness.root(context);
harness.resume();
const ids = [];
for (let n = 0; n < conversations; n++) {
  const created = await harness.commit((tx) => tx.createConversation({ ownership: { kind: "ownerless" } }), context);
  ids.push(created.id);
}
calls = commits = 0;
const times = [];
const started = performance.now();
await Promise.all(ids.map(async (conversationId) => {
  for (let run = 0; run < runs; run++) {
    const asked = performance.now();
    const turn = await harness.commit(async (tx) => {
      const turn = await tx.createTask(Turn, null, { ownership: { kind: "conversation" }, conversationId });
      await tx.appendEntry(conversationId, message("question"));
      return turn;
    }, context);
    await harness.waitForTask(turn, context);
    times.push(performance.now() - asked);
  }
}));
const seconds = (performance.now() - started) / 1000;
times.sort((a, b) => a - b);
const count = times.length;
console.log(
  "pi-durable: " + (count / seconds).toFixed(0) + " runs/s, median " + times[count >> 1].toFixed(1) + " ms, " +
  (commits / count).toFixed(1) + " commits a run, " + (commits / calls).toFixed(1) + " commits a call, " +
  ((seconds * 1000) / calls).toFixed(2) + " ms between calls",
);
process.exit(0);
