import { CacheManagerBase } from '../cache-manager';
import { splitArrayInChunks, wait } from '../utils/general';
import { BufferFetcherInput, BufferObject } from './types';

export class BufferFetcher {
  batchSize: number;
  pauseBetweenBatchesMs: number;
  onItemFetch?: BufferFetcherInput['onItemFetch'];
  onBatchFetch?: BufferFetcherInput['onBatchFetch'];
  fetcherFn;
  retryCount: number;
  retriesOnEmpty: number;
  pauseBetweenRetriesMs: number;
  failAfterRetryCount: BufferFetcherInput['failAfterRetryCount'];
  cacheManager?: CacheManagerBase;
  
  constructor({
    batchSize = 10,
    pauseBetweenBatchesMs = 1000,
    onItemFetch,
    onBatchFetch,
    fetcherFn,
    retryCount = 0,
    retriesOnEmpty = 0,
    failAfterRetryCount = true,
    pauseBetweenRetriesMs = 500,
    cacheManager
  }: BufferFetcherInput) {
    this.batchSize = batchSize;
    this.pauseBetweenBatchesMs = pauseBetweenBatchesMs;
    this.onItemFetch = onItemFetch;
    this.onBatchFetch = onBatchFetch;
    this.fetcherFn = fetcherFn;
    this.cacheManager = cacheManager;
    this.retryCount = retryCount;
    this.retriesOnEmpty = retriesOnEmpty;
    this.failAfterRetryCount = failAfterRetryCount;
    this.pauseBetweenRetriesMs = pauseBetweenRetriesMs;
  }
  
  private shouldRetryOnEmptyForUrl(url: string): boolean {
    // Extract date from URL
    // URL format: https://datafeed.dukascopy.com/datafeed/EURUSD/YYYY/MM/DD/...
    const urlParts = url.split('/');
    const yearIndex = urlParts.findIndex(part => /^\d{4}$/.test(part));
    
    if (yearIndex === -1 || yearIndex + 2 >= urlParts.length) {
      return false; // Can't determine date from URL
    }
    
    const year = parseInt(urlParts[yearIndex], 10);
    const month = parseInt(urlParts[yearIndex + 1], 10) - 1; // JS months are 0-indexed
    const day = parseInt(urlParts[yearIndex + 2], 10);
    
    // Create a UTC date
    const date = new Date(Date.UTC(year, month, day));
    const dayOfWeek = date.getUTCDay(); // 0 = Sunday, 6 = Saturday
    const hours = date.getUTCHours();
    
    // Don't retry on empty if:
    // - Saturday (6)
    // - Sunday (0) before 21:00 UTC
    // - Friday (5) after 23:00 UTC
    if (dayOfWeek === 6) { // Saturday
      return false;
    }
    
    if (dayOfWeek === 0 && hours < 21) { // Sunday before 21:00 UTC
      return false;
    }
    
    if (dayOfWeek === 5 && hours >= 23) { // Friday from 23:00 UTC onwards
      return false;
    }
    
    return true;
  }

  private async fetchBatch(urls: string[]): Promise<BufferObject[]> {
    return Promise.all(
      urls.map(async url => {
        let buffer: Buffer;
        let isCacheHit = false;
        if (this.cacheManager) {
          const bufferFromCache = await this.cacheManager.readItemFromCache(url);
          if (bufferFromCache) {
            isCacheHit = true;
            buffer = bufferFromCache;
          } else {
            buffer = await this.fetchBuffer(url);
          }
        } else {
          buffer = await this.fetchBuffer(url);
        }
        if (this.onItemFetch) {
          this.onItemFetch(url, buffer, isCacheHit);
        }

        return { url, buffer, isCacheHit };
      })
    );
  }

  /**
   * @experimental
   */
  public async fetch_optimized(urls: string[]) {
    const batches = splitArrayInChunks(urls, this.batchSize);
    for (let i = 0, n = batches.length; i < n; i++) {
      const isLastBatch = i === n - 1;
      const batchData = await this.fetchBatch(batches[i]);

      let shouldSkipBatchWait = false;

      if (this.cacheManager) {
        let wholeBatchExistsInCache = true;

        for (let j = 0, m = batchData.length; j < m; j++) {
          if (!batchData[j].isCacheHit) {
            wholeBatchExistsInCache = false;
            break;
          }
        }

        shouldSkipBatchWait = wholeBatchExistsInCache;

        await this.cacheManager.writeItemsToCache(batchData);
      }

      if (this.onBatchFetch) {
        await this.onBatchFetch(batchData, isLastBatch);
      }

      const shouldWait =
        n > 1 && !isLastBatch && !shouldSkipBatchWait && this.pauseBetweenBatchesMs;

      if (shouldWait) {
        await wait(this.pauseBetweenBatchesMs);
      }
    }

    return true as const;
  }

  public async fetch(urls: string[]): Promise<BufferObject[]> {
    const fetchedObjects: BufferObject[][] = [];

    const batches = splitArrayInChunks(urls, this.batchSize);

    for (let i = 0, n = batches.length; i < n; i++) {
      const isLastBatch = i === n - 1;
      const data = await this.fetchBatch(batches[i]);
      fetchedObjects.push(data);
      let shouldSkipBatchWait = false;

      if (this.cacheManager) {
        let wholeBatchExistsInCache = true;

        for (let j = 0, m = data.length; j < m; j++) {
          if (!data[j].isCacheHit) {
            wholeBatchExistsInCache = false;
            break;
          }
        }

        shouldSkipBatchWait = wholeBatchExistsInCache;
      }

      const shouldWait =
        n > 1 && !isLastBatch && !shouldSkipBatchWait && this.pauseBetweenBatchesMs;

      if (shouldWait) {
        await wait(this.pauseBetweenBatchesMs);
      }
    }

    const bufferObjects = ([] as BufferObject[])
      .concat(...fetchedObjects)
      .filter(({ buffer }) => buffer.length > 0);

    if (this.cacheManager) {
      await this.cacheManager.writeItemsToCache(bufferObjects);
    }

    return bufferObjects;
  }

  private async fetchBuffer(url: string): Promise<Buffer> {
    if (this.fetcherFn) {
      return this.fetcherFn(url);
    }

    let response = new Response();

    const shouldUseRegularRetry = this.retryCount > 0;
    const shouldRetryOnEmpty = this.retriesOnEmpty > 0 && this.shouldRetryOnEmptyForUrl(url);

    if (shouldUseRegularRetry || shouldRetryOnEmpty) {
      let regularRetries = 0;
      let emptyRetries = 0;
      let isTrySuccess = false;
      let errorMsg = '';
      let failureDate: Date | null = null;

      while (true) {
        const isLastRegularRetry = regularRetries === this.retryCount;
        let isCallSuccess = true;
        let isStatusOk = false;
        let isResponseWithData = false;

        try {
          response = await fetch(url);
          isCallSuccess = true;
          isStatusOk = response.status === 200;
          const contentLength = Number(response?.headers?.get('content-length') || 0);
          isResponseWithData = contentLength > 0;
        } catch (e) {
          isCallSuccess = false;
          failureDate = new Date();
          errorMsg = e instanceof Error ? e.message : JSON.stringify(e);
        }

        // If call was successful and we got a response with data, we're done
        if (isCallSuccess && isStatusOk && isResponseWithData) {
          isTrySuccess = true;
          break;
        }

        // If call was successful but response is empty, try retrying on empty
        if (isCallSuccess && isStatusOk && !isResponseWithData && shouldRetryOnEmpty) {
          emptyRetries++;
          if (emptyRetries <= this.retriesOnEmpty) {
            // Reset regular retries counter and continue retrying
            regularRetries = 0;
            await wait(this.pauseBetweenRetriesMs);
            continue;
          } else {
            // Exhausted retries on empty, but don't fail - proceed with empty response
            isTrySuccess = true;
            break;
          }
        }

        // If call was NOT successful (connection error, etc.), use regular retries
        if (!isCallSuccess || !isStatusOk) {
          regularRetries++;
          if (regularRetries <= this.retryCount) {
            // Reset empty retries counter and continue retrying
            emptyRetries = 0;
            await wait(this.pauseBetweenRetriesMs);
            continue;
          } else {
            // Exhausted regular retries
            if (this.failAfterRetryCount) {
              // Extract date and time from URL for better error reporting
              const urlParts = url.split('/');
              const yearIndex = urlParts.findIndex(part => /^\d{4}$/.test(part));
              let dateTimeInfo = '';

              if (yearIndex !== -1 && yearIndex + 2 < urlParts.length) {
                const year = urlParts[yearIndex];
                const month = urlParts[yearIndex + 1];
                const day = urlParts[yearIndex + 2];
                const hour = urlParts[yearIndex + 3] ? urlParts[yearIndex + 3].replace('h_ticks.bi5', '') : '00';
                dateTimeInfo = `Date: ${year}-${month}-${day} Hour: ${hour}:00 UTC`;
              }

              const failureTime = failureDate ? failureDate.toISOString() : new Date().toISOString();
              const errorDetails = `${errorMsg || 'Unknown error'}. ${dateTimeInfo}. Failed at: ${failureTime}`;

              throw Error(errorDetails);
            } else {
              // Don't fail, just proceed
              break;
            }
          }
        }

        // If we reach here and retries are exhausted, break
        break;
      }
    } else {
      response = await fetch(url);
    }

    return response.status === 200
    ? Buffer.from(await response.arrayBuffer())
    : Buffer.from('', 'utf8');
  }
}
