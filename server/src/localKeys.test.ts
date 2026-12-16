import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { validateKey, validateKeyLive } from "./auth.js";
import { acceptsLocalKey, parseLocalKeys } from "./localKeys.js";
import { tokenHash } from "./oauthCrypto.js";

test("issued private keys match only their configured hashes and cannot be used upstream", async () => {
  const script = fileURLToPath(new URL("../../issue-key.sh", import.meta.url));
  const output = execFileSync(script, { encoding: "utf8" });
  const [key, hash] = output.trim().split("\n").map((line) => line.split(": ")[1]);
  assert.equal(hash, tokenHash(key));
  const keys = parseLocalKeys(`${tokenHash("another")}, ${hash}`);
  assert.ok(keys);
  assert.ok(acceptsLocalKey(keys, key));
  assert.ok(!acceptsLocalKey(keys, hash));
  assert.ok(!acceptsLocalKey(keys, "another"));
  assert.ok(!acceptsLocalKey(keys, key + "x"));
  assert.deepEqual(await validateKey(key), { ok: false, reason: "invalid" });
  assert.deepEqual(await validateKeyLive(key), { ok: false, reason: "invalid" });
});

test("explicitly denying all keys stays in local mode and malformed lists fail startup", () => {
  assert.equal(parseLocalKeys(""), undefined);
  assert.equal(parseLocalKeys("none")?.size, 0);
  assert.throws(() => parseLocalKeys("local_" + "x".repeat(43)), /LOCAL_KEY_HASHES/);
  assert.throws(() => parseLocalKeys(tokenHash("abc") + ","), /LOCAL_KEY_HASHES/);
});
