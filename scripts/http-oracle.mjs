// Shared by the loopback differential and fragmented request checks.
import { execFileSync, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const repo = fileURLToPath(new URL("..", import.meta.url));
const FIXTURE_START_TIMEOUT_MS = 120_000;
const FIXTURE_STOP_TIMEOUT_MS = 10_000;

// Cold builds on Intel macOS can take longer than the startup timeout.
// Share the checkout cache with the 9P and NFS oracles and time readiness
// from spawning the actual server. Cargo tells us the exact executable.
function buildOracle() {
  const cargo = process.env.CARGO ?? (process.platform === "win32"
    ? "cargo"
    : fileURLToPath(new URL("./cargo-shared", import.meta.url)));
  const output = execFileSync(cargo, [
    "build", "--locked", "--example", "http_oracle", "--message-format=json-render-diagnostics",
  ], {
    cwd: repo,
    stdio: ["ignore", "pipe", "inherit"],
    encoding: "utf8",
    maxBuffer: 16 * 1024 * 1024,
    timeout: 20 * 60 * 1000,
  });
  for (const line of output.trim().split("\n")) {
    const item = JSON.parse(line);
    if (item.reason === "compiler-artifact" && item.target.name === "http_oracle" && item.executable) {
      return item.executable;
    }
  }
  throw new Error("Cargo did not return the HTTP fixture executable");
}

export function expectedShutdownError(error) {
  return error && ["EPIPE", "ECONNRESET", "ERR_STREAM_DESTROYED"].includes(error.code);
}

function childHasExited(child) {
  return (
    (child.exitCode !== null && child.exitCode !== undefined) ||
    (child.signalCode !== null && child.signalCode !== undefined)
  );
}

function waitForChildExit(child, timeoutMs) {
  if (childHasExited(child)) return Promise.resolve(true);
  return new Promise((resolve) => {
    let settled = false;
    let timeout;
    const cleanup = () => {
      clearTimeout(timeout);
      child.off("exit", onExit);
    };
    const finish = (exited) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve(exited);
    };
    const onExit = () => finish(true);
    child.once("exit", onExit);
    timeout = setTimeout(() => finish(false), timeoutMs);
    if (childHasExited(child)) finish(true);
  });
}

export async function startRust() {
  const executable = buildOracle();
  const child = spawn(executable, [], {
    cwd: repo,
    env: { ...process.env, RUST_BACKTRACE: "1" },
    stdio: ["pipe", "pipe", "pipe"],
  });

  const lines = createInterface({ input: child.stdout });
  const errors = [];
  const fixture = { child, errors, lines };
  const recordError = (error) => {
    errors.push(`${error?.stack ?? error}\n`);
  };
  child.stderr.on("data", (chunk) => errors.push(String(chunk)));
  child.stderr.on("error", recordError);
  child.stdout.on("error", recordError);

  // Keep an error listener for the whole fixture lifetime. In particular, an
  // asynchronous spawn failure must never become an unhandled event after the
  // readiness promise has already been created.
  child.on("error", recordError);

  try {
    fixture.ready = await new Promise((resolve, reject) => {
      let settled = false;
      const timeout = setTimeout(
        () => finishReject(new Error(`Rust fixture did not start\n${errors.join("")}`)),
        FIXTURE_START_TIMEOUT_MS,
      );
      const cleanup = () => {
        clearTimeout(timeout);
        child.off("error", onChildError);
        child.stdout.off("error", onOutputError);
        child.off("exit", onExit);
        lines.off("line", onLine);
      };
      const finishReject = (error) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(error);
      };
      const finishResolve = (value) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(value);
      };
      const onExit = (code, signal) => {
        finishReject(new Error(`Rust fixture exited ${code ?? signal}\n${errors.join("")}`));
      };
      const onLine = (line) => {
        const prefix = "MOUNT_RS_HTTP_ORACLE_READY ";
        if (!line.startsWith(prefix)) return;

        let value;
        try {
          value = JSON.parse(line.slice(prefix.length));
        } catch (error) {
          finishReject(new Error("Rust fixture readiness JSON is malformed", { cause: error }));
          return;
        }
        if (!value || typeof value !== "object") {
          finishReject(new Error("Rust fixture readiness JSON is not an object"));
          return;
        }
        for (const field of ["s3", "webdav"]) {
          if (typeof value[field] !== "string") {
            finishReject(new Error(`Rust fixture readiness JSON has no ${field} URL`));
            return;
          }
          try {
            new URL(value[field]);
          } catch (error) {
            finishReject(new Error(`Rust fixture readiness JSON has an invalid ${field} URL`, { cause: error }));
            return;
          }
        }
        finishResolve(value);
      };
      const onChildError = (error) => {
        finishReject(new Error("Rust fixture failed while starting", { cause: error }));
      };
      const onOutputError = (error) => {
        finishReject(new Error("Rust fixture output failed while starting", { cause: error }));
      };
      child.once("error", onChildError);
      child.stdout.once("error", onOutputError);
      child.once("exit", onExit);
      lines.on("line", onLine);
    });
    return fixture;
  } catch (error) {
    try {
      await stopRust(fixture);
    } catch (cleanupError) {
      throw new AggregateError(
        [error, cleanupError],
        "Rust fixture startup failed and cleanup also failed",
      );
    }
    throw error;
  }
}

export async function stopRust(fixture) {
  if (!fixture) return;
  fixture.lines?.close();
  const child = fixture.child;
  if (!child) return;

  const stdinErrors = [];
  const onStdinError = (error) => {
    // Node can report more than one expected pipe error while an already
    // closed child stdin is being torn down, especially on macOS. Keep the
    // listener installed for the whole child lifetime so a second EPIPE does
    // not become an uncaught exception; unexpected errors remain diagnostic.
    if (!expectedShutdownError(error)) stdinErrors.push(error);
  };
  let forced = false;
  let killError;
  if (!childHasExited(child)) {
    child.stdin?.on("error", onStdinError);
    try {
      if (child.stdin && !child.stdin.destroyed) child.stdin.end();
    } catch (error) {
      stdinErrors.push(error);
    }

    let exited = await waitForChildExit(child, FIXTURE_STOP_TIMEOUT_MS);
    const kill = (signal) => {
      try {
        child.kill(signal);
      } catch (error) {
        killError = error;
      }
    };
    if (!exited) {
      forced = true;
      kill("SIGTERM");
      exited = await waitForChildExit(child, FIXTURE_STOP_TIMEOUT_MS);
    }
    if (!exited) {
      kill("SIGKILL");
      exited = await waitForChildExit(child, FIXTURE_STOP_TIMEOUT_MS);
    }
    if (!exited) {
      throw new Error(
        `Rust fixture did not stop within ${FIXTURE_STOP_TIMEOUT_MS * 3}ms${
          killError ? `: ${killError.message}` : ""
        }`,
      );
    }
  }

  if (stdinErrors.length) {
    throw new Error(`Rust fixture stdin shutdown failed\n${stdinErrors.join("\n")}`);
  }
  if (forced) {
    throw new Error(`Rust fixture required forced termination\n${fixture.errors.join("")}`);
  }
  if (child.exitCode !== 0) {
    throw new Error(`Rust fixture stopped with ${child.exitCode ?? child.signalCode}\n${fixture.errors.join("")}`);
  }
}
