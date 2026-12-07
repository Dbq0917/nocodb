import fs from 'node:fs/promises';
import path from 'node:path';
import { Logger } from '@nestjs/common';
import { getToolDir } from '~/utils/nc-config/helpers';

const logger = new Logger('SearchIndexLedger');

/**
 * The on-disk record of search index rebuilds this process has not finished.
 * Written before a rebuild starts and when a shutdown drains out of time, so a
 * rolling restart — or a hard kill — never loses which tables are mid-rebuild:
 * the next boot adopts them before their index is trusted again.
 *
 * The current file is `{ version: 2, entries: [...] }`. `parseSearchIndexLedger`
 * also reads the older shapes (`{ version: 1, tables: [...] }`, `{ tables: [...] }`,
 * `{ models: [...] }` and a bare array), so a ledger written before the upgrade
 * still loads.
 */
export const SEARCH_INDEX_LEDGER_VERSION = 2;

export type SearchIndexLedgerState = 'rebuilding' | 'pending';

export interface SearchIndexLedgerEntry {
  modelId: string;
  /** `rebuilding` when the rebuild was interrupted, `pending` when it never ran. */
  state: SearchIndexLedgerState;
  /** `host:pid` of the worker that owned the rebuild, for forensics. */
  owner?: string;
  startedAt?: string;
  updatedAt?: string;
}

export function searchIndexLedgerPath(): string {
  const explicit = process.env.NC_SEARCH_INDEX_LEDGER_PATH?.trim();
  return explicit || path.join(getToolDir(), 'nc_search_index_ledger.json');
}

function normalizeLedgerEntry(item: unknown): SearchIndexLedgerEntry | null {
  if (typeof item === 'string') {
    return item ? { modelId: item, state: 'pending' } : null;
  }
  if (!item || typeof item !== 'object') return null;
  const raw = item as Record<string, unknown>;
  const modelId =
    raw.modelId ?? raw.model_id ?? raw.id ?? raw.tableId ?? raw.table_id;
  if (typeof modelId !== 'string' || !modelId) return null;
  return {
    modelId,
    state: raw.state === 'rebuilding' ? 'rebuilding' : 'pending',
    ...(typeof raw.owner === 'string' ? { owner: raw.owner } : {}),
    ...(typeof raw.startedAt === 'string' ? { startedAt: raw.startedAt } : {}),
    ...(typeof raw.updatedAt === 'string' ? { updatedAt: raw.updatedAt } : {}),
  };
}

/**
 * Parse any ledger shape, current or legacy, into entries. Throws on input
 * that is not JSON or matches no known shape; callers decide whether an
 * unreadable ledger is fatal (it is not — see `loadSearchIndexLedger`).
 */
export function parseSearchIndexLedger(raw: string): SearchIndexLedgerEntry[] {
  const data = JSON.parse(raw);
  const items = Array.isArray(data)
    ? data
    : Array.isArray(data?.entries)
    ? data.entries
    : Array.isArray(data?.tables)
    ? data.tables
    : Array.isArray(data?.models)
    ? data.models
    : null;
  if (!items) {
    throw new Error('Unrecognized search index ledger format');
  }
  const entries: SearchIndexLedgerEntry[] = [];
  for (const item of items) {
    const entry = normalizeLedgerEntry(item);
    if (entry) entries.push(entry);
  }
  return entries;
}

/** Read the ledger; a missing or unreadable file reads as empty. */
export async function loadSearchIndexLedger(
  filePath = searchIndexLedgerPath(),
): Promise<SearchIndexLedgerEntry[]> {
  let raw: string;
  try {
    raw = await fs.readFile(filePath, 'utf8');
  } catch (e: any) {
    if (e?.code !== 'ENOENT') {
      logger.warn(`Could not read search index ledger at ${filePath}: ${e}`);
    }
    return [];
  }
  try {
    return parseSearchIndexLedger(raw);
  } catch (e) {
    logger.warn(`Ignoring unreadable search index ledger at ${filePath}: ${e}`);
    return [];
  }
}

/** Write the ledger atomically: a kill mid-write never leaves a torn file. */
export async function saveSearchIndexLedger(
  entries: SearchIndexLedgerEntry[],
  filePath = searchIndexLedgerPath(),
): Promise<void> {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tmp = `${filePath}.${process.pid}.tmp`;
  await fs.writeFile(
    tmp,
    JSON.stringify({ version: SEARCH_INDEX_LEDGER_VERSION, entries }, null, 2),
  );
  await fs.rename(tmp, filePath);
}

/** Merge `entries` into the ledger, latest write per table winning. */
export async function rememberSearchIndexEntries(
  entries: SearchIndexLedgerEntry[],
  filePath = searchIndexLedgerPath(),
): Promise<void> {
  if (!entries.length) return;
  const existing = await loadSearchIndexLedger(filePath);
  const byModel = new Map(existing.map((e) => [e.modelId, e]));
  const now = new Date().toISOString();
  for (const entry of entries) {
    byModel.set(entry.modelId, {
      ...byModel.get(entry.modelId),
      ...entry,
      updatedAt: entry.updatedAt ?? now,
    });
  }
  await saveSearchIndexLedger([...byModel.values()], filePath);
}

/** Drop `modelIds` from the ledger: their rebuilds finished. */
export async function forgetSearchIndexEntries(
  modelIds: string[],
  filePath = searchIndexLedgerPath(),
): Promise<void> {
  if (!modelIds.length) return;
  const existing = await loadSearchIndexLedger(filePath);
  const drop = new Set(modelIds);
  const kept = existing.filter((e) => !drop.has(e.modelId));
  if (kept.length === existing.length) return;
  await saveSearchIndexLedger(kept, filePath);
}
