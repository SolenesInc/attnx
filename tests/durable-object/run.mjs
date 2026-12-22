// Runs the storage cases in a local Durable Object, then kills the process while it commits and
// checks that the next process has every entry that a caller was told is stored.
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
  server.get = async (target, object = "") => {
    const answer = async () => {
      const query = new URLSearchParams({ object });
      const response = await fetch(`http://127.0.0.1:${port}${target}?${query}`);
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
for (const name of cases) await server.get("/run", name);
console.log(`${cases.length} storage cases passed in a Durable Object`);

const told = new Set();
for (let kill = 1; kill <= KILLS; kill++) {
  const { get } = server;
  const enough = told.size + 100 * kill;
  let reach;
  const reached = new Promise((resolve) => (reach = resolve));
  const caller = async () => {
    for (;;) {
      for (const id of JSON.parse(await get("/grow", "grown"))) told.add(id);
      if (told.size >= enough) reach();
    }
  };
  const callers = [caller(), caller(), caller()];
  await Promise.race([reached, ...callers]);
  await server.kill();
  await Promise.allSettled(callers);
  await serve();
  const found = JSON.parse(await server.get("/entries", "grown"));
  const lost = [...told].filter((id) => !found.includes(id));
  assert.deepEqual(lost, [], "every entry that a caller was told is stored is there");
  assert.equal(new Set(found).size, found.length);
  console.log(`kill ${kill}: ${told.size} told, ${found.length} found`);
}
process.exit(0);
