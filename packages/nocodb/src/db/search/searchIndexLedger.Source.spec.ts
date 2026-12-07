import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
  forgetSearchIndexEntries,
  loadSearchIndexLedger,
  parseSearchIndexLedger,
  rememberSearchIndexEntries,
  saveSearchIndexLedger,
  SEARCH_INDEX_LEDGER_VERSION,
} from '~/db/search/searchIndexLedger';

describe('searchIndexLedger', () => {
  describe('parseSearchIndexLedger', () => {
    it('parses the current versioned format', () => {
      const entries = parseSearchIndexLedger(
        JSON.stringify({
          version: SEARCH_INDEX_LEDGER_VERSION,
          entries: [
            {
              modelId: 'm1',
              state: 'rebuilding',
              owner: 'host:1',
              startedAt: '2026-01-01T00:00:00.000Z',
            },
          ],
        }),
      );
      expect(entries).toEqual([
        {
          modelId: 'm1',
          state: 'rebuilding',
          owner: 'host:1',
          startedAt: '2026-01-01T00:00:00.000Z',
        },
      ]);
    });

    it('parses the legacy bare array of model ids', () => {
      expect(parseSearchIndexLedger(JSON.stringify(['m1', 'm2']))).toEqual([
        { modelId: 'm1', state: 'pending' },
        { modelId: 'm2', state: 'pending' },
      ]);
    });

    it('parses the legacy tables shape, strings and objects alike', () => {
      const entries = parseSearchIndexLedger(
        JSON.stringify({
          version: 1,
          tables: ['m1', { id: 'm2' }, { modelId: 'm3', state: 'rebuilding' }],
        }),
      );
      expect(entries).toEqual([
        { modelId: 'm1', state: 'pending' },
        { modelId: 'm2', state: 'pending' },
        { modelId: 'm3', state: 'rebuilding' },
      ]);
    });

    it('parses the legacy models shape', () => {
      expect(
        parseSearchIndexLedger(JSON.stringify({ models: [{ tableId: 'm1' }] })),
      ).toEqual([{ modelId: 'm1', state: 'pending' }]);
    });

    it('rejects input that matches no known shape', () => {
      expect(() => parseSearchIndexLedger(JSON.stringify({ nope: 1 }))).toThrow(
        /ledger format/,
      );
      expect(() => parseSearchIndexLedger('not json')).toThrow();
    });
  });

  describe('file roundtrip', () => {
    let dir: string;
    let filePath: string;

    beforeEach(async () => {
      dir = await fs.mkdtemp(path.join(os.tmpdir(), 'nc-search-ledger-'));
      filePath = path.join(dir, 'ledger.json');
    });

    afterEach(async () => {
      await fs.rm(dir, { recursive: true, force: true });
    });

    it('reads a missing file as empty', async () => {
      await expect(loadSearchIndexLedger(filePath)).resolves.toEqual([]);
    });

    it('reads a corrupt file as empty', async () => {
      await fs.writeFile(filePath, '{not json');
      await expect(loadSearchIndexLedger(filePath)).resolves.toEqual([]);
    });

    it('saves the current version and loads it back', async () => {
      await saveSearchIndexLedger(
        [{ modelId: 'm1', state: 'rebuilding' }],
        filePath,
      );
      const onDisk = JSON.parse(await fs.readFile(filePath, 'utf8'));
      expect(onDisk.version).toBe(SEARCH_INDEX_LEDGER_VERSION);
      await expect(loadSearchIndexLedger(filePath)).resolves.toEqual([
        { modelId: 'm1', state: 'rebuilding' },
      ]);
    });

    it('remember merges, latest write per table winning', async () => {
      await rememberSearchIndexEntries(
        [
          { modelId: 'm1', state: 'rebuilding' },
          { modelId: 'm2', state: 'pending' },
        ],
        filePath,
      );
      await rememberSearchIndexEntries(
        [{ modelId: 'm1', state: 'pending' }],
        filePath,
      );
      const entries = await loadSearchIndexLedger(filePath);
      expect(entries).toHaveLength(2);
      expect(entries.find((e) => e.modelId === 'm1')?.state).toBe('pending');
      expect(entries.find((e) => e.modelId === 'm2')?.state).toBe('pending');
    });

    it('forget drops only the listed tables', async () => {
      await rememberSearchIndexEntries(
        [
          { modelId: 'm1', state: 'pending' },
          { modelId: 'm2', state: 'pending' },
        ],
        filePath,
      );
      await forgetSearchIndexEntries(['m1'], filePath);
      await expect(loadSearchIndexLedger(filePath)).resolves.toEqual([
        expect.objectContaining({ modelId: 'm2', state: 'pending' }),
      ]);
    });
  });
});
