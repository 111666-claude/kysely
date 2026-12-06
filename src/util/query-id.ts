import { randomString } from './random-string.js'
import { isObject } from './object-utils.js'

export interface QueryId {
  readonly queryId: string
}

export function createQueryId(): QueryId {
  return new LazyQueryId()
}

class LazyQueryId implements QueryId {
  #queryId: string | undefined

  get queryId(): string {
    if (this.#queryId === undefined) {
      this.#queryId = randomString(8)
    }

    return this.#queryId
  }
}

/**
 * Attaches the query id of the query that produced an error to the error so
 * callers and logs can correlate failures with the executed query.
 *
 * The original error object, message and stack are preserved: the query id is
 * added as a single own property and the error is never wrapped. Query
 * parameters are deliberately never copied into the error (they may contain
 * secrets). Errors that can't be extended (frozen or non-object reasons) are
 * left untouched and the original error still propagates.
 */
export function markErrorWithQueryId(error: unknown, queryId: QueryId): void {
  if (!isObject(error) || 'queryId' in error) {
    return
  }

  try {
    Object.defineProperty(error, 'queryId', {
      value: queryId.queryId,
      configurable: true,
      enumerable: true,
      writable: true,
    })
  } catch {
    // The error is non-extensible or frozen. Nothing to do; the caller keeps
    // the original error.
  }
}
