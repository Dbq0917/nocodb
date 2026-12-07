import { Injectable, Logger } from '@nestjs/common';
import type { OnApplicationShutdown, OnModuleInit } from '@nestjs/common';
import { searchIndexQueue } from '~/db/search/searchIndexQueue';

/**
 * Boots the search index queue with whatever the last run left unfinished,
 * and on SIGTERM/SIGINT stops new index work, waits out the in-flight writes
 * up to the drain limit, and leaves the rest in the on-disk ledger for the
 * next boot.
 */
@Injectable()
export class SearchIndexLifecycle
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly logger = new Logger(SearchIndexLifecycle.name);

  async onModuleInit() {
    const adopted = await searchIndexQueue.restore();
    if (adopted.length) {
      this.logger.warn(
        `Adopted ${
          adopted.length
        } unfinished search index rebuild(s) from the ledger: ${adopted
          .map((e) => e.modelId)
          .join(', ')}`,
      );
    }
  }

  async onApplicationShutdown() {
    const { drained, unfinished } = await searchIndexQueue.shutdown();
    if (!drained) {
      this.logger.warn(
        `Shutdown left ${unfinished.length} search index table(s) unfinished; recorded to the ledger for the next boot`,
      );
    }
  }
}
