import assert from "node:assert/strict";
import { test } from "node:test";
import { validateKey, validateKeyLive } from "./auth.js";
import { opaqueToken } from "./oauthCrypto.js";

test("reserved access and admin keys cannot be used upstream", async () => {
  for (const prefix of ["local_", "local_admin_"]) {
    const key = prefix + opaqueToken();
    assert.deepEqual(await validateKey(key), { ok: false, reason: "invalid" });
    assert.deepEqual(await validateKeyLive(key), { ok: false, reason: "invalid" });
  }
});
