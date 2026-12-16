import { tokenHash } from "./oauthCrypto.js";

export function parseLocalKeys(value?: string): ReadonlySet<string> | undefined {
  if (!value) return undefined;
  if (value === "none") return new Set();
  const hashes = value.split(",").map((hash) => hash.trim());
  if (hashes.some((hash) => !/^[A-Za-z0-9_-]{43}$/.test(hash))) {
    throw new Error("LOCAL_KEY_HASHES must contain comma-separated SHA-256 base64url hashes or 'none'.");
  }
  return new Set(hashes);
}

export const localKeys = parseLocalKeys(process.env.LOCAL_KEY_HASHES);

export function acceptsLocalKey(keys: ReadonlySet<string>, key: string): boolean {
  return /^local_[A-Za-z0-9_-]{43}$/.test(key) && keys.has(tokenHash(key));
}
