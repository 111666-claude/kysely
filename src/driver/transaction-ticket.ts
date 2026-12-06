import type { ConnectionProvider } from './connection-provider.js'
import type { DatabaseConnection } from './database-connection.js'
import type { AbortableOperationOptions } from '../util/abort.js'
import {
  AbortedTransactionError,
  CommittedTransactionError,
  isAbortedTransactionError,
  isCommittedTransactionError,
} from './errors.js'
import { Deferred } from '../util/deferred.js'

/**
 * The terminal state of a {@link TransactionTicket}.
 *
 * `'rolled back'` and `'aborted'` both mean the transaction can't be used
 * anymore, but they preserve the existing error categories: an aborted
 * transaction rejects with {@link AbortedTransactionError}, a committed one
 * with {@link CommittedTransactionError}, and a plain rollback with the
 * historical `Transaction is already rolled back` error.
 *
 * @internal
 */
export type TransactionTicketStatus =
  'active' | 'committed' | 'rolled back' | 'aborted'

const TERMINAL_STATUSES: ReadonlySet<TransactionTicketStatus> = new Set([
  'committed',
  'rolled back',
  'aborted',
])

/**
 * The exclusive ticket held by a transaction over its single database
 * connection.
 *
 * The actual serialization of connection use is provided by the
 * `SingleConnectionProvider` queue the transaction's executor is bound to;
 * the ticket coordinates the rest of the exclusive-ownership contract:
 *
 * - the terminal state machine (`active` → committed / rolled back /
 *   aborted) with the historical error categories;
 * - an idempotent connection-lease release, so commit, rollback, an
 *   automatic abort reported by a query and duplicate or concurrent
 *   terminal calls release the underlying connection exactly once;
 * - queue occupancy counting so `Kysely.destroy` can wait for the
 *   transaction's queued/running operations to drain.
 *
 * {@link settled} resolves once the ticket is terminal, all operations have
 * settled and the lease has been released. {@link whenDrained} resolves once
 * the operation count reaches zero; idle tickets resolve immediately, so a
 * caller that leaves a controlled transaction open doesn't block shutdown.
 *
 * @internal
 */
export class TransactionTicket {
  readonly #releaseLease?: () => void
  readonly #settledDeferred = new Deferred<void>()

  #status: TransactionTicketStatus = 'active'
  #operations = 0
  #leaseReleased = false
  #drainWaiters: Array<() => void> = []

  constructor(releaseLease?: () => void) {
    this.#releaseLease = releaseLease
  }

  /**
   * The current transaction status.
   */
  get status(): TransactionTicketStatus {
    return this.#status
  }

  /**
   * Resolves when the transaction has reached a terminal state, its
   * operations have settled and the underlying connection lease was
   * released.
   */
  get settled(): Promise<void> {
    return this.#settledDeferred.promise
  }

  /**
   * Resolves once every operation currently queued or running on the
   * transaction has settled. Idle tickets resolve immediately.
   */
  whenDrained(): Promise<void> {
    if (this.#operations === 0) {
      return Promise.resolve()
    }

    return new Promise<void>((resolve) => {
      this.#drainWaiters.push(resolve)
    })
  }

  /**
   * Marks an operation as queued/running. The asserting executor calls this
   * for every `provideConnection` entry, which is the single choke point for
   * queries, streams and transaction commands.
   */
  operationStarted(): void {
    this.#operations++
  }

  /**
   * Marks an operation as settled and wakes drain waiters when the queue is
   * empty.
   */
  operationSettled(): void {
    this.#operations--

    if (this.#operations === 0) {
      const waiters = this.#drainWaiters
      this.#drainWaiters = []

      for (const resolve of waiters) {
        resolve()
      }

      this.#resolveSettledIfDone()
    }
  }

  /**
   * Throws the appropriate transaction-closed error when the ticket is no
   * longer active. Called both synchronously when an operation is requested
   * and again inside the connection queue slot, so operations queued behind
   * a terminal command fail instead of touching the connection.
   */
  assertActive(): void {
    if (this.#status === 'aborted') {
      throw new AbortedTransactionError()
    }

    if (this.#status === 'committed') {
      throw new CommittedTransactionError()
    }

    if (this.#status !== 'active') {
      throw new Error('Transaction is already rolled back')
    }
  }

  /**
   * Applies the error-to-terminal-state mapping used by query and command
   * executors. Errors marked as aborted/committed by the driver end the
   * transaction and release the lease. Other errors leave the ticket active
   * so statement-level failures (e.g. a constraint violation that only rolls
   * back the statement) don't kill the transaction.
   */
  noteError(error: unknown): void {
    if (this.#status !== 'active') {
      return
    }

    if (isAbortedTransactionError(error)) {
      this.#terminate('aborted')
    } else if (isCommittedTransactionError(error)) {
      this.#terminate('committed')
    }
  }

  /**
   * Marks the transaction committed and releases the connection lease once.
   */
  commit(): void {
    this.#terminate('committed')
  }

  /**
   * Marks the transaction rolled back and releases the connection lease once.
   * Safe to call from a `finally` block even when the rollback command failed.
   */
  rollback(): void {
    this.#terminate('rolled back')
  }

  /**
   * Releases the underlying controlled-connection lease exactly once.
   *
   * For callback transactions the outer connection provider owns the actual
   * driver release and no lease callback is passed; for controlled
   * transactions this resolves the lease's release deferred, which makes the
   * outer provider return the connection.
   */
  release(): void {
    if (this.#leaseReleased) {
      return
    }

    this.#leaseReleased = true
    this.#releaseLease?.()
    this.#resolveSettledIfDone()
  }

  #terminate(status: Exclude<TransactionTicketStatus, 'active'>): void {
    if (this.#status !== 'active') {
      return
    }

    this.#status = status
    this.release()
    this.#resolveSettledIfDone()
  }

  #resolveSettledIfDone(): void {
    if (!TERMINAL_STATUSES.has(this.#status)) {
      return
    }

    if (this.#operations > 0) {
      return
    }

    if (this.#releaseLease !== undefined && !this.#leaseReleased) {
      return
    }

    this.#settledDeferred.resolve()
  }
}

/**
 * A connection provider wrapper that counts the ticket's queued/running
 * operations so `destroy` can wait for the queue to drain.
 *
 * It uses a linear `async`/`await` + `finally` chain (the same pattern as
 * {@link DefaultConnectionProvider}) instead of attaching a detached
 * `then` observer to the returned promise: the latter interferes with V8's
 * async stack trace linking for errors thrown deep in the queue.
 *
 * @internal
 */
export class TransactionOperationCounter implements ConnectionProvider {
  readonly #ticket: TransactionTicket
  readonly #provider: ConnectionProvider

  constructor(ticket: TransactionTicket, provider: ConnectionProvider) {
    this.#ticket = ticket
    this.#provider = provider
  }

  async provideConnection<T>(
    consumer: (connection: DatabaseConnection) => Promise<T>,
    options?: AbortableOperationOptions,
  ): Promise<T> {
    this.#ticket.operationStarted()

    try {
      return await this.#provider.provideConnection(consumer, options)
    } finally {
      this.#ticket.operationSettled()
    }
  }
}
