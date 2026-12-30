import assert from "node:assert/strict";
import test from "node:test";
import { run, runtimeCases } from "./cli-commands.mjs";

test("only the CLI library is prebuilt before either bounded runtime case", async () => {
  const calls = [];
  await runtimeCases(async (label, command, args, options) => {
    assert.equal(command, "scripts/cargo-shared");
    calls.push({ label, args, options });
    return true;
  }, "scripts/cargo-shared");
  assert.deepEqual(calls.map((call) => call.label),
    ["rust-cli-runtime-build", "memory-runtime", "sqlite-runtime"]);
  const common = ["test", "--quiet", "--offline", "--locked", "-p", "mount-rs-cli", "--lib"];
  assert.deepEqual(calls[0].args, [...common, "--no-run"]);
  assert.equal(calls[0].options.timeoutMs, 45 * 60_000);
  for (const { label, args, options } of calls.slice(1)) {
    const provider = label.split("-")[0];
    assert.deepEqual(args.slice(0, common.length), common);
    assert.equal(args[common.length],
      `runtime::tests::structured_${provider}_storage_is_a_live_provider_composition`);
    assert.ok(args.includes("--exact"));
    assert.ok(!args.includes("--no-run"));
    assert.deepEqual(options, { expectOneTest: true });
  }
});

test("a failed build is not retried under the runtime limits", async () => {
  const labels = [];
  await runtimeCases(async (label) => {
    labels.push(label);
    return false;
  }, "scripts/cargo-shared");
  assert.deepEqual(labels, ["rust-cli-runtime-build"]);
});

test("a noisy command cannot block on an unread pipe or count an empty filter as a pass", async () => {
  for (const passed of [1, 0]) {
    const result = await run(process.execPath, ["-e", `
      console.error("e".repeat(1024 * 1024));
      console.log("o".repeat(1024 * 1024));
      console.log("test result: ok. ${passed} passed; 0 failed; 0 ignored; 0 measured; 52 filtered out");
    `], { timeoutMs: 10_000, expectOneTest: true });
    assert.deepEqual(result, passed === 1
      ? { ok: true }
      : { ok: false, reason: "expected-one-passing-test" });
  }
});
