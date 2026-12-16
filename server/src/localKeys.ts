import type { Pool, PoolClient } from "pg";
import { pool } from "./db.js";
import { tokenHash } from "./oauthCrypto.js";

export const hashPattern = /^[A-Za-z0-9_-]{43}$/;
export const keyNamePattern = /^[a-z0-9][a-z0-9_-]{0,47}$/;

export class LocalKeys {
  constructor(private readonly db: Pool) {}

  async initialize() {
    await this.db.query(`
      CREATE TABLE IF NOT EXISTS local_access_keys (
        key_hash TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        revoked_at TIMESTAMPTZ
      );
      CREATE UNIQUE INDEX IF NOT EXISTS local_access_keys_active_name
        ON local_access_keys (name) WHERE revoked_at IS NULL;
    `);
  }

  async has(hash: string, db: Pool | PoolClient = this.db) {
    const result = await db.query(
      "SELECT 1 FROM local_access_keys WHERE key_hash = $1 AND revoked_at IS NULL", [hash],
    );
    return result.rowCount === 1;
  }

  async accepts(key: string) {
    return /^local_[A-Za-z0-9_-]{43}$/.test(key) && this.has(tokenHash(key));
  }

  async issue(name: string, hash: string) {
    const result = await this.db.query(
      "INSERT INTO local_access_keys (name, key_hash) VALUES ($1, $2) ON CONFLICT DO NOTHING",
      [name, hash],
    );
    return result.rowCount === 1;
  }

  async list() {
    const result = await this.db.query<{ name: string; issued_at: Date; id: string }>(
      `SELECT name, issued_at, left(key_hash, 16) AS id FROM local_access_keys
       WHERE revoked_at IS NULL ORDER BY name`,
    );
    return result.rows;
  }

  async revoke(name: string, id: string) {
    const result = await this.db.query(
      `UPDATE local_access_keys SET revoked_at = now()
       WHERE name = $1 AND left(key_hash, 16) = $2 AND revoked_at IS NULL`, [name, id],
    );
    return result.rowCount === 1;
  }
}

export const adminHash = process.env.LOCAL_ADMIN_HASH?.trim();
if (adminHash && adminHash !== "none" && !hashPattern.test(adminHash)) {
  throw new Error("LOCAL_ADMIN_HASH must be a SHA-256 base64url digest or 'none'.");
}
export const localKeys = adminHash ? new LocalKeys(pool) : undefined;
