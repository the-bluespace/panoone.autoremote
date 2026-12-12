import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { createReadStream } from "node:fs";
import { join } from "node:path";
import { spawn } from "node:child_process";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const receiver = await readFile(new URL("./receiver.py", import.meta.url));
const command = "python3 -c \"import base64; exec(compile(base64.b64decode('" + receiver.toString("base64") + "'), 'AutoRemote', 'exec'))\"";

export async function transfer({ host, root, files, userHome, agentSocket }, { signal } = {}) {
  if (!/^[a-z0-9][a-z0-9_.@-]*$/i.test(host)) throw new Error("Invalid SSH host");
  const gitSsh = join(process.env.ProgramFiles || "C:/Program Files", "Git/usr/bin/ssh.exe");
  const executable = process.platform === "win32" && existsSync(gitSsh) ? gitSsh : "ssh";
  const child = spawn(executable, ["-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
    "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3", "--", host, command], {
    windowsHide: true, stdio: ["pipe", "pipe", "pipe"], signal,
    env: { ...process.env, HOME: userHome, USERPROFILE: userHome, ...(agentSocket ? { SSH_AUTH_SOCK: agentSocket } : {}) },
  });
  let out = "", err = "";
  child.stdout.setEncoding("utf8").on("data", value => { out = (out + value).slice(-262144); });
  child.stderr.setEncoding("utf8").on("data", value => { err = (err + value).slice(-2048); });
  const exit = new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("close", code => code === 0 ? resolve() : reject(new Error(err.trim() || "SSH exited with " + code)));
  });
  async function* body() {
    yield Buffer.from(JSON.stringify({ root, files: files.map(({ id, name, bytes, sha }) => ({ id, name, bytes, sha })) }) + "\n");
    for (const file of files) {
      if (file.bytes <= 0) throw new Error("Empty image");
      yield* createReadStream(file.path, { end: file.bytes - 1 });
    }
  }
  try {
    await Promise.all([exit, pipeline(Readable.from(body()), child.stdin)]);
    return { receipts: JSON.parse(out) };
  } finally {
    child.kill();
  }
}
