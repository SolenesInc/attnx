return (names, ask, end, put, get, program) => {
  const waiting = new Map();
  let count = 0;
  // Why no call can be made until the program hears a result.
  let full;
  const show = (value) =>
    typeof value === "string" ? value : JSON.stringify(value);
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
  const wordsOf = (name) =>
    name
      .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
      .split(/[^a-zA-Z0-9]+/)
      .filter(Boolean)
      .map((word) => word.toLowerCase());
  const variantsOf = (name) => {
    const words = wordsOf(name);
    if (words.length === 0) return [];
    const cap = (word) => word[0].toUpperCase() + word.slice(1);
    const pascal = words.map(cap).join("");
    const camel = words[0] + words.slice(1).map(cap).join("");
    const variants = [
      name.toLowerCase(),
      name.toUpperCase(),
      name.replace(/[^a-zA-Z0-9_$]/g, "_"),
      pascal,
      camel,
      words.join("_"),
      words.join("_").toUpperCase(),
      words.join("-"),
      words.join("."),
      words.join(""),
    ];
    if (name.includes("__")) {
      const segments = name.split("__");
      const last = segments.pop();
      const prefix = segments.map((s) => s.replace(/[^a-zA-Z0-9_$]/g, "_")).join("__");
      const lastWords = wordsOf(last);
      if (lastWords.length > 0) {
        const lastPascal = lastWords.map(cap).join("");
        const lastCamel = lastWords[0] + lastWords.slice(1).map(cap).join("");
        for (const suffix of [
          last.toLowerCase(),
          lastWords.join("_"),
          lastCamel,
          lastPascal,
        ]) {
          variants.push(`${prefix}__${suffix}`);
        }
      }
    }
    return variants;
  };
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
  const aliases = new Map();
  for (const name of names) {
    for (const alias of variantsOf(name)) {
      if (
        alias === "then" ||
        alias === "toJSON" ||
        alias === "__proto__" ||
        alias in tools
      ) {
        continue;
      }
      if (!aliases.has(alias)) aliases.set(alias, name);
      else if (aliases.get(alias) !== name) aliases.set(alias, null);
    }
  }
  for (const [alias, canonical] of aliases) {
    if (canonical) {
      Object.defineProperty(tools, alias, {
        value: tools[canonical],
        enumerable: false,
      });
    }
  }
  Object.freeze(tools);
  return {
    hear(call, isError, isJson, text) {
      const { resolve, reject } = waiting.get(call);
      waiting.delete(call);
      full = undefined;
      if (isError) reject(new Error(text));
      else resolve(isJson ? JSON.parse(text) : text);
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
