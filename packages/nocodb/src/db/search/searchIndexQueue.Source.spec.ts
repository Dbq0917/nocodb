import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('searchIndexQueue', () => {
  const ctx = {} as any;
  let dir: string;
  let ledgerPath: string;

  beforeEach(async () => {
    jest.resetModules();
    dir = await fs.mkdtemp(path.join(os.tmpdir(), 'nc-search-queue-'));
    ledgerPath = path.join(dir, 'ledger.json');
    process.env.NC_SEARCH_INDEX_LEDGER_PATH = ledgerPath;
    process.env.NC_SEARCH_INDEX_LOCK_WAIT_MS = '300';
    process.env.NC_SEARCH_INDEX_LOCK_STALE_MS = '1000';
  });

  afterEach(async () => {
    delete process.env.NC_SEARCH_INDEX_LEDGER_PATH;
    delete process.env.NC_SEARCH_INDEX_LOCK_WAIT_MS;
    delete process.env.NC_SEARCH_INDEX_LOCK_STALE_MS;
    await fs.rm(dir, { recursive: true, force: true });
  });

  const loadQueue = async () =>
    (await import('~/db/search/searchIndexQueue')).searchIndexQueue;
  const loadLedger = async () => await import('~/db/search/searchIndexLedger');
  const loadLock = async () => await import('~/db/search/searchIndexLock');

  it('blocks a rebuild while the table is held, runs it after release', async () => {
    const queue = await loadQueue();
    const release = await queue.hold(ctx, 'm1');
    let ran = false;
    const rebuildP = queue.rebuild(ctx, 'm1', async () => {
      ran = true;
    });
    await sleep(50);
    expect(ran).toBe(false);
    release();
    const res = await rebuildP;
    expect(res.ran).toBe(true);
    expect(ran).toBe(true);
  });

  it('blocks new holds while a rebuild runs', async () => {
    const queue = await loadQueue();
    let finish!: () => void;
    const gate = new Promise<void>((r) => (finish = r));
    const rebuildP = queue.rebuild(ctx, 'm1', async () => {
      await gate;
    });
    await sleep(20);
    let held = false;
    const holdP = queue.hold(ctx, 'm1').then((release) => {
      held = true;
      return release;
    });
    await sleep(50);
    expect(held).toBe(false);
    finish();
    const release = await holdP;
    expect(held).toBe(true);
    await rebuildP;
    release();
  });

  it('serializes concurrent rebuilds of the same table', async () => {
    const queue = await loadQueue();
    let active = 0;
    let maxActive = 0;
    const fn = async () => {
      active++;
      maxActive = Math.max(maxActive, active);
      await sleep(50);
      active--;
    };
    await Promise.all([
      queue.rebuild(ctx, 'm1', fn),
      queue.rebuild(ctx, 'm1', fn),
    ]);
    expect(maxActive).toBe(1);
  });

  it('reads unavailable during a rebuild and available after it', async () => {
    const queue = await loadQueue();
    const { loadSearchIndexLedger } = await loadLedger();
    let during: boolean | undefined;
    let ledgerDuring: unknown;
    await queue.rebuild(ctx, 'm1', async () => {
      during = queue.isAvailable('m1');
      ledgerDuring = await loadSearchIndexLedger();
    });
    expect(during).toBe(false);
    // recorded before the rebuild starts, so a kill mid-rebuild is not lost
    expect(ledgerDuring).toEqual([
      expect.objectContaining({ modelId: 'm1', state: 'rebuilding' }),
    ]);
    expect(queue.isAvailable('m1')).toBe(true);
    await expect(loadSearchIndexLedger()).resolves.toEqual([]);
  });

  it('keeps a failed rebuild unavailable and pending in the ledger', async () => {
    const queue = await loadQueue();
    const { loadSearchIndexLedger } = await loadLedger();
    await expect(
      queue.rebuild(ctx, 'm1', async () => {
        throw new Error('boom');
      }),
    ).rejects.toThrow('boom');
    expect(queue.isAvailable('m1')).toBe(false);
    expect(queue.pendingRebuilds()).toContain('m1');
    await expect(loadSearchIndexLedger()).resolves.toEqual([
      expect.objectContaining({ modelId: 'm1', state: 'pending' }),
    ]);
  });

  it('drains in-flight holds within the shutdown limit', async () => {
    const queue = await loadQueue();
    const release = await queue.hold(ctx, 'm1');
    const shutdownP = queue.shutdown(1000);
    setTimeout(release, 100);
    const res = await shutdownP;
    expect(res.drained).toBe(true);
    expect(res.unfinished).toEqual([]);
  });

  it('leaves undrained tables in the ledger when the limit hits', async () => {
    const queue = await loadQueue();
    const { loadSearchIndexLedger } = await loadLedger();
    const release = await queue.hold(ctx, 'm1');
    const res = await queue.shutdown(100);
    expect(res.drained).toBe(false);
    expect(res.unfinished).toEqual(['m1']);
    await expect(loadSearchIndexLedger()).resolves.toEqual([
      expect.objectContaining({ modelId: 'm1', state: 'pending' }),
    ]);
    release();
  });

  it('rejects new holds and rebuilds once draining', async () => {
    const queue = await loadQueue();
    const shutdownP = queue.shutdown(50);
    await expect(queue.hold(ctx, 'm1')).rejects.toThrow(/draining/);
    await expect(queue.rebuild(ctx, 'm1', async () => {})).rejects.toThrow(
      /draining/,
    );
    await shutdownP;
  });

  it('adopts a legacy ledger on restore and clears tables as they rebuild', async () => {
    const queue = await loadQueue();
    await fs.writeFile(
      ledgerPath,
      JSON.stringify({ version: 1, tables: ['m1', { id: 'm2' }] }),
    );
    const adopted = await queue.restore();
    expect(adopted.map((e) => e.modelId).sort()).toEqual(['m1', 'm2']);
    expect(queue.isAvailable('m1')).toBe(false);
    expect(queue.pendingRebuilds().sort()).toEqual(['m1', 'm2']);
    await queue.rebuild(ctx, 'm1', async () => {});
    expect(queue.isAvailable('m1')).toBe(true);
    expect(queue.pendingRebuilds()).toEqual(['m2']);
  });

  it('skips the rebuild when another worker holds the lock', async () => {
    const queue = await loadQueue();
    const { searchIndexLockPath } = await loadLock();
    await fs.writeFile(
      searchIndexLockPath('m1'),
      JSON.stringify({ owner: 'other-host:1' }),
    );
    const res = await queue.rebuild(ctx, 'm1', async () => {
      throw new Error('must not run');
    });
    expect(res.ran).toBe(false);
  });

  it('reclaims a stale lock left by a killed worker', async () => {
    const queue = await loadQueue();
    const { searchIndexLockPath } = await loadLock();
    const lockPath = searchIndexLockPath('m1');
    await fs.writeFile(lockPath, JSON.stringify({ owner: 'dead:1' }));
    const old = new Date(Date.now() - 10_000);
    await fs.utimes(lockPath, old, old);
    let ran = false;
    const res = await queue.rebuild(ctx, 'm1', async () => {
      ran = true;
    });
    expect(res.ran).toBe(true);
    expect(ran).toBe(true);
  });
});
