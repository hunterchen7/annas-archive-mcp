#!/usr/bin/env node
import { randomBytes, createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync, unlinkSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { spawnSync } from "node:child_process";

const dir = process.env.AA_MCP_HOME || join(homedir(), ".config", "aa-mcp");
const config = join(dir, "admin.json");
const digest = value => createHash("sha256").update(value).digest("base64url");
const generate = prefix => prefix + randomBytes(32).toString("base64url");
const save = (file, value) => writeFileSync(file, value + "\n", { flag: "wx", mode: 0o600 });
const usage = "Usage: aa-mcp init https://your-server | list | issue NAME | copy NAME | revoke NAME";

async function main(command, name, ...extra) {
  if (extra.length) throw new Error(usage);
  if (command === "init" && name) {
    const { origin, protocol, hostname } = new URL(name);
    if (name !== origin && name !== origin + "/") throw new Error("Use the server origin only.");
    if (protocol !== "https:" && !(protocol === "http:" && hostname === "127.0.0.1")) {
      throw new Error("Use HTTPS for remote administration.");
    }
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const token = generate("local_admin_");
    save(config, JSON.stringify({ origin, token }));
    console.log("LOCAL_ADMIN_HASH=" + digest(token));
    return;
  }

  if (!["issue", "copy", "list", "revoke"].includes(command)) throw new Error(usage);
  if (command === "list" ? name !== undefined : !name || !/^[a-z0-9][a-z0-9_-]{0,47}$/.test(name)) {
    throw new Error("Use one lowercase name with at most 48 letters, digits, underscores or hyphens.");
  }
  const { origin, token } = JSON.parse(readFileSync(config, "utf8"));
  const request = (method, path = "", data) => fetch(origin + "/api/keys" + path, {
    method, redirect: "error", signal: AbortSignal.timeout(15000),
    headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: JSON.stringify(data),
  });
  const response = await request("GET");
  if (!response.ok) throw new Error("Cannot list keys (HTTP " + response.status + ").");
  const keys = await response.json();
  if (command === "list") {
    console.log("NAME\tISSUED (UTC)");
    for (const item of keys) console.log(item.name + "\t" + item.issued_at);
    return;
  }
  const entry = keys.find(item => item.name === name);
  const file = id => join(dir, name + "-" + id + ".txt");
  if (command === "issue") {
    if (entry) throw new Error("That name already has an active key.");
    const key = generate("local_");
    const hash = digest(key);
    const filename = file(hash.slice(0, 16));
    // Save before registration so even a lost response cannot strand an active key.
    save(filename, key);
    const issued = await request("POST", "", { name, hash });
    if (issued.status === 409) unlinkSync(filename);
    if (issued.status !== 201) throw new Error("Could not issue key (HTTP " + issued.status + ").");
    console.log(filename);
    return;
  }
  if (!entry || !/^[a-zA-Z0-9_-]{16}$/.test(entry.id)) throw new Error("No active key with this name.");
  if (command === "revoke") {
    const result = await request("DELETE", "/" + name + "/" + entry.id);
    if (result.status !== 204) throw new Error("Revocation failed (HTTP " + result.status + ").");
    console.log("Revoked " + name);
    return;
  }
  const key = readFileSync(file(entry.id), "utf8").trim();
  if (digest(key).slice(0, 16) !== entry.id) throw new Error("Key file does not match the registry.");
  if (spawnSync("/usr/bin/pbcopy", { input: key }).status !== 0) throw new Error("Clipboard unavailable.");
  console.log("Copied the key for " + name + " to the clipboard.");
}

main(...process.argv.slice(2)).catch(error => {
  console.error(error instanceof SyntaxError ? "Invalid CLI configuration or response." : error.message);
  process.exitCode = 1;
});
