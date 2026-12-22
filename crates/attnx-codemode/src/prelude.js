return (names, ask, end, program) => {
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
      Promise.resolve(tools)
        .then(program)
        .then(show)
        .then(
          (text) => end(false, text),
          (error) => end(true, reason(error)),
        );
    },
  };
};
