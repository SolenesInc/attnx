return (names, ask, end, put, get, program) => {
  const waiting = new Map();
  let count = 0;
  // Why no call can be made until the program hears a result.
  let full;
  const show = (value) =>
    typeof value === "string" ? value : JSON.stringify(value, null, 2);
  // Text that was cut in the middle of a character is not Unicode, which arguments must be.
  const whole = (_, value) => (typeof value === "string" ? value.toWellFormed() : value);
  const write = (args) => {
    const text = JSON.stringify(args);
    return text.includes("\\ud") ? JSON.stringify(args, whole) : text;
  };
  const checkJson = (value, seen) => {
    if (value === null || typeof value === "boolean" || typeof value === "string") {
      return;
    }
    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        throw new TypeError("store values must be finite JSON numbers");
      }
      return;
    }
    if (typeof value !== "object") {
      throw new TypeError(`store values must be JSON, not ${typeof value}`);
    }
    if (seen.has(value)) {
      throw new TypeError("store values cannot be circular");
    }
    seen.add(value);
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i += 1) {
        if (value[i] === undefined) {
          throw new TypeError("store arrays cannot contain undefined");
        }
        checkJson(value[i], seen);
      }
    } else {
      const proto = Object.getPrototypeOf(value);
      if (proto !== Object.prototype && proto !== null) {
        throw new TypeError("store values must be plain JSON objects or arrays");
      }
      for (const key of Object.keys(value)) {
        const prop = value[key];
        if (prop !== undefined) {
          checkJson(prop, seen);
        }
      }
    }
    seen.delete(value);
  };
  const store = (key, value) => {
    if (typeof key !== "string" || key.length === 0) {
      throw new TypeError("store key must be a non-empty string");
    }
    if (value === undefined) {
      put(key, undefined);
      return;
    }
    checkJson(value, new Set());
    put(key, write(value));
  };
  const load = (key) => {
    if (typeof key !== "string") {
      throw new TypeError("load key must be a string");
    }
    const raw = get(key);
    return raw === undefined ? undefined : JSON.parse(raw);
  };
  const reason = (error) => {
    try {
      if (error instanceof Error) {
        return String(error.stack).replace(/\n    at .* \(attnx:\d+:\d+\)/g, "");
      }
      return `Uncaught ${typeof error === "object" ? show(error) : String(error)}`;
    } catch {
      return "Uncaught, and what was thrown has no text";
    }
  };
  const tools = {};
  for (const name of names) {
    tools[name] = (args = {}) =>
      new Promise((resolve, reject) => {
        if (typeof args !== "object" || args === null || Array.isArray(args)) {
          throw new TypeError(`tools.${name} takes its arguments as one object`);
        }
        full ??= ask(name, write(args));
        if (full) throw new Error(full);
        waiting.set(count, { resolve, reject });
        count += 1;
      });
  }
  Object.freeze(tools);
  return {
    hear(call, isError, text) {
      const { resolve, reject } = waiting.get(call);
      waiting.delete(call);
      full = undefined;
      if (isError) reject(new Error(text));
      else resolve(text);
    },
    start() {
      Promise.resolve()
        .then(() => program(tools, store, load)())
        .then(show)
        .then(
          (text) => end(false, text),
          (error) => end(true, reason(error)),
        );
    },
  };
};
