// Runs the storage cases in a local Durable Object. Then kills the process while callers store
// entries and a task walks on, and checks that the next process has every entry that a caller was
// told is stored, and that the task goes on from its last step. At last it does the same with a
// program that a model wrote, and lets such programs run into their limits.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import workerd from "workerd";

const KILLS = 5;
const folder = import.meta.dirname;
const data = mkdtempSync(path.join(tmpdir(), "attnx-durable-object-"));
let server;

process.on("exit", () => {
  server?.process.kill("SIGKILL");
  rmSync(data, { recursive: true, force: true });
});
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"]) process.on(signal, () => process.exit(1));

async function serve() {
  const flags = ["--data-dir", data, "--socket-addr", "http=127.0.0.1:0", "--control-fd", "3"];
  const child = spawn(workerd.default, ["serve", path.join(folder, "wrangler.jsonc"), ...flags], {
    stdio: ["ignore", "inherit", "pipe", "pipe"],
  });
  const exited = new Promise((resolve) => child.once("exit", resolve));
  // A panic in wasm leaves its request without an answer, so the log is what tells.
  const broken = new Promise((_, reject) => {
    createInterface({ input: child.stderr }).on("line", (line) => {
      console.error(line);
      if (line.includes("panicked at")) reject(new Error(line));
    });
  });
  broken.catch(() => {});
  server = { process: child };
  const port = await new Promise((resolve, reject) => {
    exited.then((code) => reject(new Error(`workerd exited with ${code} before it listened`)));
    createInterface({ input: child.stdio[3] }).on("line", (line) => {
      const message = JSON.parse(line);
      if (message.event === "listen") resolve(message.port);
    });
  });
  server.get = async (target, object = "", posted) => {
    const answer = async () => {
      const query = new URLSearchParams({ object });
      const url = `http://127.0.0.1:${port}${target}?${query}`;
      const response = await fetch(url, posted && { method: "POST", body: posted });
      const body = await response.text();
      assert.ok(response.ok, `${response.status} ${body}`);
      return body;
    };
    try {
      return await Promise.race([answer(), broken]);
    } catch (cause) {
      throw new Error(`${target} ${object} failed`, { cause });
    }
  };
  server.kill = async () => {
    child.kill("SIGKILL");
    await exited;
  };
}

await serve();
await server.get("/sql", "sql");
const cases = JSON.parse(await server.get("/cases"));
for (const name of cases) await server.get("/case", name);
console.log(`${cases.length} storage cases passed in a Durable Object`);

const told = new Set();
const session = "killed";
const stored = async () => {
  const said = JSON.parse(await server.get("/said", session));
  const steps = said.map(([, step]) => step).filter((step) => step !== null);
  return { ids: said.map(([id]) => id), steps };
};
let walked = 0;
for (let kill = 1; kill <= KILLS; kill++) {
  const { get } = server;
  const enough = told.size + 100 * kill;
  let reach;
  const reached = new Promise((resolve) => (reach = resolve));
  const caller = async () => {
    for (;;) {
      told.add(JSON.parse(await get("/say", session)));
      if (told.size >= enough) reach();
    }
  };
  const running = [get("/walk", session), caller(), caller(), caller()];
  await Promise.race([reached, ...running]);
  await server.kill();
  await Promise.allSettled(running);
  await serve();
  const { ids, steps } = await stored();
  const lost = [...told].filter((id) => !ids.includes(id));
  assert.deepEqual(lost, [], "every entry that a caller was told is stored is there");
  assert.deepEqual(steps, [...steps.keys()], "the task made each step once, in order");
  assert.ok(steps.length > walked, "the task went on after the last kill");
  walked = steps.length;
  console.log(`kill ${kill}: ${told.size} told and found, ${walked} steps`);
}
const walk = server.get("/walk", session);
await server.get("/say", session);
await server.get("/stop", session);
const { result } = JSON.parse(await walk);
assert.equal(result, (await stored()).steps.length, "the task ended after its last step");
console.log(`the task ended after ${result} steps and ${KILLS} kills`);

const CALLS = 300;
const marks = async () => JSON.parse(await server.get("/marks", "program"));
const program = async (code, object = "program") => {
  const began = performance.now();
  const result = JSON.parse(await server.get("/program", object, code));
  return { result, seconds: ((performance.now() - began) / 1000).toFixed(1) };
};
const code = `
  let lost = 0;
  for (let number = 0; number < ${CALLS}; number++) {
    await tools.mark({ number }).catch(() => (lost += 1));
  }
  return lost;
`;
await marks();
for (const enough of [100, 200]) {
  const running = program(code).catch(() => {});
  while ((await marks()).length < enough);
  await server.kill();
  await running;
  await serve();
}
const lost = Number((await program(code)).result);
const marked = await marks();
assert.deepEqual(marked, [...new Set(marked)].sort((a, b) => a - b), "each call ran once");
assert.ok(marked.length >= CALLS - lost && lost <= 2, "each kill cost at most the call that ran");
console.log(`a program made ${CALLS} calls over 2 kills, which cut off ${lost}`);

for (const [name, code, why] of [
  ["loops", "while (true) {}", "computed for too long"],
  ["grows", "const all = []; while (true) all.push({ number: all.length })", "MB in memory"],
]) {
  const { result, seconds } = await program(code, name);
  assert.ok(result.includes(why), result);
  console.log(`a program that ${name} without an end was stopped after ${seconds} s`);
}
process.exit(0);
