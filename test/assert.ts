const results: { name: string; ok: boolean; detail: string }[] = [];

export function check(name: string, condition: boolean, detail = ""): void {
  results.push({ name, ok: condition, detail });
  const mark = condition ? "\x1b[32mPASS\x1b[0m" : "\x1b[31mFAIL\x1b[0m";
  process.stdout.write(`${mark}  ${name}${detail ? `\n        ${detail}` : ""}\n`);
}

export function checkEqual<T>(name: string, actual: T, expected: T): void {
  check(name, Object.is(actual, expected), `expected=${JSON.stringify(expected)} actual=${JSON.stringify(actual)}`);
}

export function section(title: string): void {
  process.stdout.write(`\n\x1b[1m── ${title} ──\x1b[0m\n`);
}

export function summary(): { passed: number; failed: number; ok: boolean } {
  const passed = results.filter((r) => r.ok).length;
  const failed = results.length - passed;
  return { passed, failed, ok: failed === 0 };
}

export function failureList(): { name: string; detail: string }[] {
  return results.filter((r) => !r.ok).map(({ name, detail }) => ({ name, detail }));
}
