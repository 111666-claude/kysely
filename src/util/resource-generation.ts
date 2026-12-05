/**
 * The stable error thrown when an operation is attempted against a resource
 * generation that has already been closed (for example after calling
 * `Kysely.destroy()`).
 *
 * The message matches the long-standing `RuntimeDriver`/dialect guard error so
 * existing code and tests that match on it keep working.
 */
export function createDriverDestroyedError(): Error {
  return new Error('driver has already been destroyed')
}

let resourceGenerationCounter = 0

/**
 * Binds the lifetime of a driver, the connections it acquires and the queries
 * and streams executed through them to a single resource generation (epoch).
 *
 * A generation starts active and is closed exactly once when the owning
 * `Kysely` instance is destroyed. Closing it:
 *
 *  - marks the generation closed so new connection acquisitions are rejected
 *    with the stable "driver has already been destroyed" error, and
 *  - aborts {@link signal} so every query/stream bound to the generation
 *    cancels its unfinished reads (via the abort signal handed to connections
 *    and, for streams, via iterator `return()`).
 *
 * The generation itself never releases connections. Release accounting stays
 * with the connection provider / driver and is paired one-to-one with each
 * acquisition.
 *
 * @internal
 */
export class ResourceGeneration {
  readonly #id: number
  readonly #controller = new AbortController()

  #closed = false
  #closeReason: unknown

  constructor() {
    this.#id = ++resourceGenerationCounter
  }

  /**
   * The generation's epoch number. Mostly useful for logging and debugging.
   */
  get id(): number {
    return this.#id
  }

  /**
   * Aborted when the generation is closed. Operations combine this signal with
   * their own caller-provided abort signal.
   */
  get signal(): AbortSignal {
    return this.#controller.signal
  }

  /**
   * `true` once {@link close} has been called.
   */
  get isClosed(): boolean {
    return this.#closed
  }

  /**
   * The reason used to abort {@link signal} when the generation was closed.
   * `undefined` while active.
   */
  get closeReason(): unknown {
    return this.#closeReason
  }

  /**
   * Throws the stable destroyed error if the generation is closed. Called
   * before acquiring a connection.
   */
  assertActive(): void {
    if (this.#closed) {
      throw createDriverDestroyedError()
    }
  }

  /**
   * Closes the generation. This is idempotent and synchronous: the closed flag
   * is visible immediately and the root abort signal is fired (its listeners
   * run on their normal microtask dispatch).
   *
   * The optional `reason` becomes the abort reason seen by bound operations.
   * When omitted, the stable driver-destroyed error is used. The original
   * underlying driver close error is propagated separately by
   * `RuntimeDriver.destroy` and must be passed there, not here.
   */
  close(reason?: unknown): void {
    if (this.#closed) {
      return
    }

    this.#closed = true
    this.#closeReason = reason ?? createDriverDestroyedError()

    if (!this.#controller.signal.aborted) {
      this.#controller.abort(this.#closeReason)
    }
  }
}
