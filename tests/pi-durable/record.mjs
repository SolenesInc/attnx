// Runs every session in sessions/ through pi-durable and writes what it stored beside it, in
// <name>.stored.json. The test crates/attnx-sqlite/tests/pi_durable.rs runs the same sessions
// through attnx and compares. Run "npm ci --ignore-scripts && npm run record" after changing a session.
import { copyFileSync, existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createModels } from "@earendil-works/pi-ai";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import {
  createRegistry, defineDoc, defineDocFamily, defineExtension, defineSignal, defineTask, Harness, ROOT_CONVERSATION_ID,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";

const document = { version: 1, initial: () => ({}), checkpointWhen: () => false };
const docs = {
  notes: defineDoc({ ...document, kind: "notes", scope: "conversation", history: "latest", fork: "current" }),
  draft: defineDoc({ ...document, kind: "draft", scope: "conversation", history: "latest", fork: "initial" }),
  plan: defineDoc({ ...document, kind: "plan", scope: "conversation", history: "rewindable", fork: "asOf" }),
  todo: defineDocFamily({
    ...document, kind: "todo", family: true, scope: "conversation", history: "rewindable", fork: "current",
  }),
  settings: defineDoc({ ...document, kind: "settings", scope: "session" }),
  progress: defineDoc({ ...document, kind: "progress", scope: "task" }),
};
const Answer = defineSignal({ name: "answer", version: 1, schema: { type: "string" } });
const PHASES = ["start", "a", "b", "c"];

class Recording {
  folder = mkdtempSync(path.join(tmpdir(), "attnx-pi-durable-"));
  processes = 0;
  now = 0;
  names = new Map([["root", ROOT_CONVERSATION_ID]]);
  hanging = new Set();
  answers = [];

  async open() {
    this.file = path.join(this.folder, this.processes + ".db");
    this.hanging = new Set();
    this.storage = await openNodeSqliteStorage(this.file);
    const registry = createRegistry();
    registry.install(defineExtension({ name: "scripted", tasks: [this.task()] }));
    this.harness = await Harness.open(
      this.storage, { models: createModels(), registry, now: () => this.now }, context,
    );
    await this.harness.root(context);
    this.harness.resume();
  }

  /** The next process finds what this one stored, and this one is never heard of again. */
  async crash() {
    const before = this.file;
    this.processes++;
    for (const end of ["", "-wal"])
      if (existsSync(before + end)) copyFileSync(before + end, path.join(this.folder, this.processes + ".db" + end));
    await this.open();
  }

  async reopen() {
    await this.harness.close(context);
    const before = this.file;
    this.processes++;
    copyFileSync(before, path.join(this.folder, this.processes + ".db"));
    await this.open();
  }

  id(name) {
    const id = this.names.get(name);
    if (id === undefined) throw new Error("nothing is called " + name);
    return id;
  }

  async step(step) {
    if (step.commit) await this.harness.commit((tx) => this.apply(tx, step.commit), context);
    if (step.abort) await this.harness.abortTask(this.id(step.abort), context);
    if (step.abortConversation) {
      const conversation = await this.harness.conversation(this.id(step.abortConversation), context);
      await conversation.abort(context, { background: step.background === true });
    }
    if (step.pass) this.now += step.pass;
    if (step.crash) await this.crash();
    if (step.reopen) await this.reopen();
    this.harness.resume();
    await this.quiet();
  }

  async apply(tx, ops, self) {
    const id = (name) => (name === "self" ? self : this.id(name));
    const named = (op, record) => op.as && this.names.set(op.as, record);
    const owner = (name) => (name ? { kind: "task", taskId: id(name) } : { kind: "ownerless" });
    const place = (op) => [...(op.of ? [id(op.of)] : []), ...(op.key ? [op.key] : [])];
    // pi-durable reads records only before the first write.
    for (const { submission } of ops) if (submission) await tx.submission(id(submission));
    for (const { op, ...given } of ops) {
      switch (op) {
        case "conversation":
          named(given, (await tx.createConversation({ ownership: owner(given.owner) })).id);
          break;
        case "fork": {
          const options = { ownership: owner(given.owner) };
          named(given, (await tx.forkConversation(id(given.of), id(given.at), options)).id);
          break;
        }
        case "entry": {
          const { as, in: conversation, head, edits, ...draft } = given;
          if (head) draft.head = head === "self" ? head : id(head);
          if (edits) draft.edits = edits.map((edit) => ({ ...edit, target: id(edit.target) }));
          named(given, (await tx.appendEntry(id(conversation), draft)).id);
          break;
        }
        case "submission": {
          const { as, in: conversation, notify, ...record } = given;
          if (notify) record.notify = { taskId: id(notify.task), key: notify.key };
          named(given, (await tx.createSubmission({ ...record, conversationId: id(conversation) })).id);
          break;
        }
        case "place":
          tx.placeSubmission(id(given.submission), id(given.entry));
          break;
        case "settle": {
          const { submission, answer, ...why } = given;
          const end = answer ? { status: "done", answer: id(answer) } : { status: "unanswered", ...why };
          tx.settleSubmission(id(submission), end);
          break;
        }
        case "document":
          Object.assign(await tx.doc(docs[given.kind], ...place(given), ...(given.key ? [null] : [])), given.set);
          break;
        case "retire":
          await tx.retireDoc(docs[given.kind], ...place(given));
          break;
        case "task": {
          const { background, abandonOnRestart } = given;
          const ownership = given.owner ? owner(given.owner) : { kind: "conversation" };
          const options = { ownership, background, abandonOnRestart };
          if (given.in) options.conversationId = id(given.in);
          named(given, await tx.createTask(this.scripted, given.input, options));
          break;
        }
        case "signal":
          this.answers.push(await tx.signal(id(given.task), Answer, given.key, given.value));
          break;
        default:
          throw new Error("no such op " + op);
      }
    }
  }

  task() {
    const phase = async (task, runtime, context) => {
      const name = task.abortRequested ? "abort" : task.state.checkpoint.phase;
      const script = task.input[name] ?? { aborted: "asked to" };
      if (script.memo) await runtime.memo(script.memo.name, script.memo.value, context);
      if (script.throws) throw new Error(script.throws);
      if (script.hangs) {
        this.hanging.add(task.id);
        await new Promise((_, stop) => runtime.signal.addEventListener("abort", () => stop(runtime.signal.reason)));
      }
      await runtime.commit(async (tx) => {
        await this.apply(tx, script.ops ?? [], task.id);
        return this.state(script, task.id);
      }, context);
    };
    this.scripted = defineTask({
      name: "scripted",
      version: 1,
      initial: () => ({ phase: "start" }),
      phases: Object.fromEntries(PHASES.map((name) => [name, phase])),
      abort: phase,
    });
    return this.scripted;
  }

  state(script, self) {
    const id = (name) => (name === "self" ? self : this.id(name));
    const end = (outcome) => ({ status: "terminal", outcome });
    const { go, sleep, wait } = script;
    if (go) return { status: "running", checkpoint: { phase: go } };
    if (sleep) {
      const signals = sleep.signals?.map((key) => Answer.key(key));
      const until = sleep.until === undefined ? {} : { until: sleep.until };
      return { status: "sleeping", checkpoint: { phase: sleep.then }, ...until, ...(signals ? { signals } : {}) };
    }
    if (wait) return { status: "waiting", checkpoint: { phase: wait.then }, on: wait.on.map(id), policy: wait.policy };
    if ("done" in script) return end({ status: "completed", result: script.done });
    if (script.fails) return end({ status: "failed", error: { message: script.fails } });
    if (script.aborted) return end({ status: "aborted", reason: script.aborted });
    return undefined;
  }

  /** Waits until every task has ended, is parked, or hangs in its phase. */
  async quiet() {
    for (let calm = 0; calm < 5; calm++) {
      await new Promise((resolve) => setImmediate(resolve));
      const tasks = await this.all((cursor) => this.storage.scanTasks({}, 100, cursor, context));
      const busy = ({ id, state }) =>
        state.status === "pending" || (state.status === "running" && !this.hanging.has(id));
      if (tasks.some(busy)) calm = 0;
    }
  }

  async all(scan) {
    const items = [];
    let cursor;
    do {
      const page = await scan(cursor);
      items.push(...page.items);
      cursor = page.next;
    } while (cursor !== undefined);
    return items;
  }

  async stored() {
    const { storage } = this;
    const conversations = await this.all((cursor) => storage.scanConversations({}, 100, cursor, context));
    const tasks = await this.all((cursor) => storage.scanTasks({}, 100, cursor, context));
    const submissions = await this.all((cursor) => storage.scanSubmissions({}, 100, cursor, context));
    const visible = {};
    const entries = new Map();
    for (const { id } of conversations) {
      const query = { conversationId: id, order: "ascending" };
      const seen = await this.all((cursor) => storage.scanEntries(query, 100, cursor, context));
      visible[id] = seen.map((entry) => entry.id);
      for (const entry of seen) entries.set(entry.id, entry);
    }
    const documents = [];
    const scopes = [
      { kind: "session" },
      ...conversations.map(({ id }) => ({ kind: "conversation", conversationId: id })),
      ...tasks.map(({ id }) => ({ kind: "task", taskId: id })),
    ];
    for (const scope of scopes) {
      const found = await this.all((cursor) => storage.scanDocuments({ scope, at: "current" }, 100, cursor, context));
      for (const { id, kind } of found) {
        if (kind.startsWith("pi.")) continue;
        documents.push(await storage.document(id, "current", context));
      }
    }
    return { answers: this.answers, conversations, visible, entries: [...entries.values()], tasks, submissions, documents };
  }
}

/** JSON with one record on each line. */
function lines(stored) {
  const list = (items) => (Array.isArray(items) ? "[\n" + items.map((item) => "  " + JSON.stringify(item)).join(",\n") + "\n ]" : JSON.stringify(items));
  return "{\n" + Object.entries(stored).map(([name, items]) => " " + JSON.stringify(name) + ": " + list(items)).join(",\n") + "\n}\n";
}

const folder = path.join(import.meta.dirname, "sessions");
for (const file of readdirSync(folder)) {
  if (file.endsWith(".stored.json")) continue;
  const name = file.replace(/\.json$/, "");
  const steps = JSON.parse(readFileSync(path.join(folder, file), "utf8"));
  const recording = new Recording();
  await recording.open();
  for (const [number, step] of steps.entries()) {
    await recording.step(step).catch((cause) => {
      throw new Error(name + ": step " + number + " failed", { cause });
    });
  }
  writeFileSync(path.join(folder, name + ".stored.json"), lines(await recording.stored()));
  rmSync(recording.folder, { recursive: true, force: true });
  console.log("recorded " + name);
}
process.exit(0);
