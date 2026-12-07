import fs from 'node:fs/promises';
import { hostname } from 'node:os';
import { searchEnvInt } from '~/db/search/searchEnv';
import { searchIndexLedgerPath } from '~/db/search/searchIndexLedger';

/**
 * One rebuild per table across every worker that shares the tool dir. The
 * lock is a file next to the ledger, created exclusively; its owner touches
 * it on a heartbeat, so a lock whose owner was killed goes stale and is
 * reclaimed instead of blocking the table forever.
 */

/** How long a rebuild waits for another worker's lock before giving up. */
export const searchIndexLockWaitMs = () =>
  searchEnvInt('NC_SEARCH_INDEX_LOCK_WAIT_MS', 60_000, 0);

/** A lock untouched for this long is treated as abandoned and reclaimed. */
export const searchIndexLockStaleMs = () =>
  searchEnvInt('NC_SEARCH_INDEX_LOCK_STALE_MS', 120_000, 1_000);

const POLL_MS = 250;

export interface SearchIndexLock {
  release(): Promise<void>;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function searchIndexLockPath(modelId: string): string {
  return `${searchIndexLedgerPath()}.${modelId}.lock`;
}

/**
 * Take the table's rebuild lock, waiting up to `waitMs` for a live owner's
 * lock and reclaiming stale ones. `null` when another worker still owns it —
 * the caller must not run its own rebuild then, or the two would race and
 * the later finisher would silently win.
 */
export async function acquireSearchIndexLock(
  modelId: string,
  waitMs = searchIndexLockWaitMs(),
): Promise<SearchIndexLock | null> {
  const filePath = searchIndexLockPath(modelId);
  const deadline = Date.now() + waitMs;
  for (;;) {
    try {
      const handle = await fs.open(filePath, 'wx');
      await handle.writeFile(
        JSON.stringify({
          owner: `${hostname()}:${process.pid}`,
          pid: process.pid,
          host: hostname(),
          startedAt: new Date().toISOString(),
        }),
      );
      await handle.close();
      const heartbeat = setInterval(() => {
        const now = new Date();
        void fs.utimes(filePath, now, now).catch(() => {});
      }, Math.max(500, Math.floor(searchIndexLockStaleMs() / 3)));
      heartbeat.unref?.();
      let released = false;
      return {
        async release() {
          if (released) return;
          released = true;
          clearInterval(heartbeat);
          await fs.unlink(filePath).catch(() => {});
        },
      };
    } catch (e: any) {
      if (e?.code !== 'EEXIST') throw e;
      try {
        const stat = await fs.stat(filePath);
        if (Date.now() - stat.mtimeMs > searchIndexLockStaleMs()) {
          await fs.unlink(filePath).catch(() => {});
          continue;
        }
      } catch {
        // The lock vanished between open and stat; retry immediately.
        continue;
      }
      if (Date.now() >= deadline) return null;
      await sleep(Math.min(POLL_MS, Math.max(1, deadline - Date.now())));
    }
  }
}
