// Has a model write a program in a local Durable Object and kills the process while the program runs.
// Checks that the next process goes on with it and that no call runs twice. Then lets such programs
// run into their limits. tireless tests storage and tasks in a Durable Object.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import workerd from "workerd";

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
  server.get = async (target, object, posted) => {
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
