import { spawn } from "node:child_process";

export const buildTimeoutMs = 45 * 60_000;
const repositoryRoot = new URL("../../", import.meta.url);

export function run(command, args, { timeoutMs = 120_000, expectOneTest = false } = {}) {
  return new Promise((resolveResult) => {
    // Never echo provider output. An unread pipe can also block a noisy child.
    const child = spawn(command, args, {
      cwd: repositoryRoot,
      stdio: ["ignore", expectOneTest ? "pipe" : "ignore", "ignore"],
    });
    let summary = "";
    child.stdout?.setEncoding("utf8").on("data", (chunk) => {
      summary = (summary + chunk).slice(-512);
    });
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGTERM");
    }, timeoutMs);
    child.on("error", () => {
      clearTimeout(timer);
      resolveResult({ ok: false, reason: "spawn" });
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      if (timedOut || code !== 0) {
        resolveResult({ ok: false, reason: timedOut ? "timeout" : "exit-" + String(code) });
      } else if (expectOneTest && !/^test result: ok\. 1 passed; 0 failed; 0 ignored;/m.test(summary)) {
        // Cargo exits successfully if a renamed test no longer matches.
        resolveResult({ ok: false, reason: "expected-one-passing-test" });
      } else {
        resolveResult({ ok: true });
      }
    });
  });
}

export async function runtimeCases(commandCase, cargoShared) {
  // Both tests live in src/runtime.rs. A filter alone still builds every CLI
  // integration target. Prebuild the library tests for standalone runs too.
  const args = ["test", "--quiet", "--offline", "--locked", "-p", "mount-rs-cli", "--lib"];
  const built = await commandCase(
    "rust-cli-runtime-build",
    cargoShared,
    [...args, "--no-run"],
    { timeoutMs: buildTimeoutMs },
  );
  if (!built) return;
  for (const provider of ["memory", "sqlite"]) {
    const name = `runtime::tests::structured_${provider}_storage_is_a_live_provider_composition`;
    await commandCase(
      `${provider}-runtime`,
      cargoShared,
      [...args, name, "--", "--exact", "--nocapture", "--color", "never"],
      { expectOneTest: true },
    );
  }
}
