import { Logger } from '@nestjs/common';
import { hostname } from 'node:os';
import type { NcContext } from '~/interface/config';
import { searchEnvInt } from '~/db/search/searchEnv';
import {
  forgetSearchIndexEntries,
  loadSearchIndexLedger,
  rememberSearchIndexEntries,
  type SearchIndexLedgerEntry,
} from '~/db/search/searchIndexLedger';
import { acquireSearchIndexLock } from '~/db/search/searchIndexLock';

// Search indexes are EE; EE shadows this file.

const logger = new Logger('SearchIndexQueue');

/** Thrown to work that arrives after shutdown started draining. */
export class SearchIndexDrainingError extends Error {
  readonly code = 'ERR_SEARCH_INDEX_DRAINING';

  constructor() {
    super('Search index is draining for shutdown');
    this.name = 'SearchIndexDrainingError';
  }
}

export interface SearchIndexRebuildResult<T> {
  /** False when another worker owns the table's rebuild lock; `fn` never ran. */
  ran: boolean;
  value?: T;
}

export interface SearchIndexShutdownResult {
  /** True when every write and rebuild finished inside the drain limit. */
  drained: boolean;
  /** Tables still mid-write or mid-rebuild at the limit; recorded to the ledger. */
  unfinished: string[];
}

/** How long shutdown waits for in-flight work before giving up. */
export const searchIndexDrainTimeoutMs = () =>
  searchEnvInt('NC_SEARCH_INDEX_DRAIN_TIMEOUT_MS', 30_000, 0);

interface ModelGate {
  writers: number;
  rebuilding: boolean;
  rebuildsQueued: number;
  listeners: Array<() => void>;
}

const gates = new Map<string, ModelGate>();
/** Tables whose index is not to be trusted: mid-rebuild or adopted unfinished. */
const unavailable = new Set<string>();
const pending = new Map<string, SearchIndexLedgerEntry>();
let draining = false;
let shutdownPromise: Promise<SearchIndexShutdownResult> | null = null;

const workerId = () => `${hostname()}:${process.pid}`;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function gateFor(modelId: string): ModelGate {
  let gate = gates.get(modelId);
  if (!gate) {
    gate = { writers: 0, rebuilding: false, rebuildsQueued: 0, listeners: [] };
    gates.set(modelId, gate);
  }
  return gate;
}

function poke(gate: ModelGate) {
  const listeners = gate.listeners.splice(0);
  for (const listener of listeners) listener();
}

function waitUntil(gate: ModelGate, cond: () => boolean): Promise<void> {
  return new Promise((resolve) => {
    const check = () => {
      if (cond()) resolve();
      else gate.listeners.push(check);
    };
    check();
  });
}

function maybeSweep(modelId: string, gate: ModelGate) {
  if (
    gate.writers === 0 &&
    !gate.rebuilding &&
    gate.rebuildsQueued === 0 &&
    gate.listeners.length === 0
  ) {
    gates.delete(modelId);
  }
}

export const searchIndexQueue = {
  /**
   * Holds the table's index writes until the returned release runs. A queued
   * or running rebuild makes the hold wait its turn; once shutdown starts
   * draining, new holds are rejected instead of queued.
   */
  async hold(_context: NcContext, modelId: string): Promise<() => void> {
    if (draining) throw new SearchIndexDrainingError();
    const gate = gateFor(modelId);
    await waitUntil(
      gate,
      () => draining || (!gate.rebuilding && gate.rebuildsQueued === 0),
    );
    if (draining) throw new SearchIndexDrainingError();
    gate.writers++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      gate.writers--;
      poke(gate);
      maybeSweep(modelId, gate);
    };
  },

  /**
   * Run `fn` as the table's only rebuild: it waits out in-flight writes, no
   * write starts until it finishes, and the table's index reads as
   * unavailable until `fn` completes. The rebuild is recorded in the ledger
   * before it starts, so a kill mid-rebuild is adopted by the next boot.
   * Across workers, the table's lock file serializes rebuilds; when another
   * worker owns it, `fn` does not run and the result is `{ ran: false }`.
   */
  async rebuild<T>(
    _context: NcContext,
    modelId: string,
    fn: () => Promise<T>,
  ): Promise<SearchIndexRebuildResult<T>> {
    if (draining) throw new SearchIndexDrainingError();
    const gate = gateFor(modelId);
    gate.rebuildsQueued++;
    poke(gate);
    try {
      await waitUntil(
        gate,
        () => draining || (gate.writers === 0 && !gate.rebuilding),
      );
      if (draining) throw new SearchIndexDrainingError();
    } finally {
      gate.rebuildsQueued--;
    }
    gate.rebuilding = true;
    try {
      const lock = await acquireSearchIndexLock(modelId);
      if (!lock) {
        // Another worker owns the rebuild; trust the ledger's word on whether
        // the table is still waiting on it.
        const entry = (await loadSearchIndexLedger()).find(
          (e) => e.modelId === modelId,
        );
        if (entry) pending.set(modelId, entry);
        else {
          pending.delete(modelId);
          unavailable.delete(modelId);
        }
        return { ran: false };
      }
      try {
        unavailable.add(modelId);
        const startedAt = new Date().toISOString();
        const entry: SearchIndexLedgerEntry = {
          modelId,
          state: 'rebuilding',
          owner: workerId(),
          startedAt,
          updatedAt: startedAt,
        };
        pending.set(modelId, entry);
        await rememberSearchIndexEntries([entry]);
        try {
          const value = await fn();
          unavailable.delete(modelId);
          pending.delete(modelId);
          await forgetSearchIndexEntries([modelId]);
          return { ran: true, value };
        } catch (e) {
          // Unfinished rebuilds never read as available; the ledger keeps the
          // table so the next boot — or a retry — picks it up.
          const failed: SearchIndexLedgerEntry = {
            ...entry,
            state: 'pending',
            updatedAt: new Date().toISOString(),
          };
          pending.set(modelId, failed);
          await rememberSearchIndexEntries([failed]);
          throw e;
        }
      } finally {
        await lock.release();
      }
    } finally {
      gate.rebuilding = false;
      poke(gate);
      maybeSweep(modelId, gate);
    }
  },

  /**
   * Stop taking new work and wait out what is in flight, up to `timeoutMs`.
   * Whatever is still running then is written to the ledger as pending, so
   * the next boot adopts it instead of trusting a half-rebuilt index.
   */
  async shutdown(
    timeoutMs = searchIndexDrainTimeoutMs(),
  ): Promise<SearchIndexShutdownResult> {
    if (shutdownPromise) return shutdownPromise;
    shutdownPromise = (async () => {
      draining = true;
      for (const gate of gates.values()) poke(gate);
      const deadline = Date.now() + timeoutMs;
      for (;;) {
        const busy = [...gates.values()].some(
          (g) => g.writers > 0 || g.rebuilding || g.rebuildsQueued > 0,
        );
        if (!busy || Date.now() >= deadline) break;
        await sleep(Math.min(50, Math.max(1, deadline - Date.now())));
      }
      const unfinished = [...gates.entries()]
        .filter(([, g]) => g.writers > 0 || g.rebuilding)
        .map(([modelId]) => modelId);
      if (unfinished.length) {
        const now = new Date().toISOString();
        const entries: SearchIndexLedgerEntry[] = unfinished.map((modelId) => ({
          modelId,
          state: 'pending' as const,
          owner: workerId(),
          startedAt: pending.get(modelId)?.startedAt ?? now,
          updatedAt: now,
        }));
        for (const entry of entries) {
          unavailable.add(entry.modelId);
          pending.set(entry.modelId, entry);
        }
        await rememberSearchIndexEntries(entries);
        logger.warn(
          `Search index drain hit its ${timeoutMs}ms limit; left ${
            unfinished.length
          } table(s) in the ledger: ${unfinished.join(', ')}`,
        );
      }
      return { drained: unfinished.length === 0, unfinished };
    })();
    return shutdownPromise;
  },

  /**
   * Adopt whatever a previous run left in the ledger — including the legacy
   * ledger formats — so those tables are rebuilt before their index is
   * trusted again.
   */
  async restore(): Promise<SearchIndexLedgerEntry[]> {
    const entries = await loadSearchIndexLedger();
    for (const entry of entries) {
      unavailable.add(entry.modelId);
      pending.set(entry.modelId, entry);
    }
    return entries;
  },

  /** False while a rebuild is unfinished or adopted from the ledger. */
  isAvailable(modelId: string): boolean {
    return !unavailable.has(modelId);
  },

  /** Tables adopted or failed, still waiting on a finished rebuild. */
  pendingRebuilds(): string[] {
    return [...pending.keys()];
  },
};
