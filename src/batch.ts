import { Code, ConnectError } from '@connectrpc/connect'
import type { QueueGate, Verdict } from './gate.js'
import { log } from './logger.js'

export interface BatchConfig {
  readonly maxSize: number
  readonly maxWaitMs: number
  readonly maxQueueSize: number
}

const DEFAULT_BATCH_CONFIG: BatchConfig = {
  maxSize: 100,
  maxWaitMs: 5000,
  maxQueueSize: 10_000,
}

/** Hard cap per BatchCreate and BatchIdentify request, enforced by their protos. */
const MAX_BATCH = 1000

// gRPC codes that indicate client errors or server rejections retrying cannot fix:
// InvalidArgument(3), NotFound(5), AlreadyExists(6), PermissionDenied(7),
// FailedPrecondition(9), Unimplemented(12), Unauthenticated(16).
const PERMANENT_GRPC_CODES = new Set([3, 5, 6, 7, 9, 12, 16])

const isPermanentError = (err: unknown): boolean => {
  if (err instanceof ConnectError) {
    return PERMANENT_GRPC_CODES.has(err.code)
  }
  // Non-Connect errors (TypeError, etc.) are code/data bugs retrying can't fix.
  return true
}

export interface Sink<T> {
  sendBatch: (items: T[]) => Promise<unknown>
}

/** Thrown by a sink that delivered the first `sent` items of a batch before failing with `cause`. */
export class PartialSendError extends Error {
  readonly sent: number

  constructor(sent: number, cause: unknown) {
    super(`batch failed after ${sent} item(s) were delivered`, { cause })
    this.name = 'PartialSendError'
    this.sent = sent
  }
}

/** Thrown by a sink whose server took the batch but refused the items at `indexes`, which a retry can't deliver. */
export class RefusedError extends Error {
  readonly indexes: readonly number[]

  constructor(indexes: readonly number[], message: string) {
    super(message)
    this.name = 'RefusedError'
    this.indexes = indexes
  }
}

export interface ItemNames {
  readonly one: string
  readonly many: string
}

export const IDENTIFY_NAMES: ItemNames = { one: 'identify', many: 'identifies' }

const EVENT_NAMES: ItemNames = { one: 'event', many: 'events' }

/** Defaults missing or invalid settings (warning on invalid) and clamps `maxSize` to the request cap. */
export const resolveBatchConfig = (partialConfig?: Partial<BatchConfig>): BatchConfig => {
  const cfg = { ...DEFAULT_BATCH_CONFIG, ...partialConfig }
  const validated = (name: string, value: number, min: number, fallback: number): number => {
    // Counts (min >= 1) must be integers; a duration (maxWaitMs, min 0) may be fractional.
    if (min >= 1 && !Number.isInteger(value)) {
      log.warn(`batch.${name} must be an integer, using default.`)
      return fallback
    }
    if (value < min) {
      log.warn(`batch.${name} must be >= ${min}, using default.`)
      return fallback
    }
    return value
  }

  const maxSize = validated('maxSize', cfg.maxSize, 1, DEFAULT_BATCH_CONFIG.maxSize)
  if (maxSize > MAX_BATCH) {
    log.warn(`batch.maxSize exceeds the ${MAX_BATCH}-item request cap, clamping to ${MAX_BATCH}.`)
  }
  return {
    maxSize: Math.min(MAX_BATCH, maxSize),
    maxWaitMs: validated('maxWaitMs', cfg.maxWaitMs, 0, DEFAULT_BATCH_CONFIG.maxWaitMs),
    maxQueueSize: validated('maxQueueSize', cfg.maxQueueSize, 1, DEFAULT_BATCH_CONFIG.maxQueueSize),
  }
}

/** What the gate stopped a send with: a hold, or a failed CheckCompatibility call. */
type Stop = Exclude<Verdict, { kind: 'run' }>

/**
 * In-memory batching transport. Items accumulate and flush on a size or interval
 * trigger; transient send failures keep items queued for retry, permanent failures
 * dead-letter via `onError`. `close()` drains and reports anything still undelivered.
 * With `sizeOf`, a request is also cut before its items pass `maxBytes`; a bigger item goes alone.
 * Each drain asks `gate` first: while it holds, or can't get an answer, the items stay queued
 * until the gate's next check.
 */
export const createBatchedTransport = <T>(
  inner: Sink<T>,
  partialConfig: Partial<BatchConfig> = {},
  onError: (err: unknown, items: T[]) => void = () => {},
  {
    gate,
    names = EVENT_NAMES,
    sizeOf,
    maxBytes = Number.POSITIVE_INFINITY,
  }: { gate: QueueGate; names?: ItemNames; sizeOf?: (item: T) => number; maxBytes?: number },
) => {
  const count = (n: number): string => `${n} ${n === 1 ? names.one : names.many}`

  // A throwing onError would abort the drain and silently drop the remaining chunks, and an async one
  // that rejects would be an unhandled rejection, which ends the process.
  const safeOnError = (err: unknown, items: T[]): void => {
    const failed = (cbErr: unknown) => log.error(`onError callback threw; ${count(items.length)} may be lost:`, cbErr)
    try {
      Promise.resolve(onError(err, items)).catch(failed)
    } catch (cbErr) {
      failed(cbErr)
    }
  }

  const { maxSize, maxWaitMs, maxQueueSize } = resolveBatchConfig(partialConfig)

  let buffer: T[] = []
  let timer: ReturnType<typeof setTimeout> | null = null
  let inflight: Promise<void> = Promise.resolve()
  let closed = false

  const clearTimer = () => {
    if (timer !== null) {
      clearTimeout(timer)
      timer = null
    }
  }

  const scheduleFlush = (delayMs = maxWaitMs) => {
    if (timer !== null || closed) {
      return
    }
    timer = setTimeout(() => {
      timer = null
      void flush()
    }, delayMs)
    // Unref so a pending flush timer never keeps the Node process alive on its own; close() and
    // flush() still drain explicitly. (Optional-chained: a no-op where unref is unavailable.)
    timer.unref?.()
  }

  const chunkEnd = (batch: T[], start: number): number => {
    let end = start
    let bytes = 0
    while (end < batch.length && end - start < maxSize) {
      const size = sizeOf?.(batch[end]) ?? 0
      if (end > start && bytes + size > maxBytes) {
        break
      }
      bytes += size
      end++
    }
    return end
  }

  const sendChunk = async (chunk: T[]): Promise<{ err: unknown; unsent: T[]; stop?: Stop } | null> => {
    try {
      await inner.sendBatch(chunk)
      return null
    } catch (thrown) {
      let err = thrown
      let unsent = chunk
      if (thrown instanceof PartialSendError) {
        err = thrown.cause
        unsent = chunk.slice(thrown.sent)
      } else if (thrown instanceof RefusedError) {
        const refused = new Set(thrown.indexes)
        unsent = chunk.filter((_, i) => refused.has(i))
      }
      if (err instanceof ConnectError && err.code === Code.Unimplemented) {
        // The server may have changed since the gate's answer, so ask again before dropping anything.
        const verdict = await gate.recheck()
        if (verdict.kind !== 'run') {
          return { err, unsent, stop: verdict }
        }
      }
      if (isPermanentError(err)) {
        // A refusal is about the data, so its stack trace would only point into the SDK.
        const reason = err instanceof RefusedError ? err.message : err
        log.error(`Permanent error, ${count(unsent.length)} dropped (will NOT retry):`, reason)
        safeOnError(err, unsent)
        return null
      }
      return { err, unsent }
    }
  }

  // Drains are serialized so a retry goes out ahead of anything queued after it.
  let queued: Promise<void> | null = null
  // Set while a retry waits out its delay, so new items reaching maxSize don't cut the wait short.
  let retrying = false

  // Puts unsent items back at the front, in order, and retries them after delayMs.
  const requeue = (unsent: T[], delayMs: number) => {
    // concat, not unshift(...): spreading a large backlog into a call throws a RangeError.
    buffer = unsent.concat(buffer)
    const overflow = buffer.length - maxQueueSize
    if (overflow > 0) {
      log.warn(`Queue full, dropping oldest ${count(overflow)}`)
      safeOnError(new Error(`queue overflow: dropped oldest ${count(overflow)}`), buffer.splice(0, overflow))
    }
    retrying = true
    clearTimer()
    scheduleFlush(delayMs)
  }

  // The failed CheckCompatibility call last warned about, so each failure is warned about once.
  let warnedFailure: unknown
  // Keeps items the gate stopped until its next check, or reports them once closed. `answered` is
  // the Unimplemented a send got, which the items carry when the re-ask about it failed.
  const stopped = (items: T[], stop: Stop, answered?: unknown) => {
    if (!closed) {
      if (stop.kind === 'failed' && stop.error !== warnedFailure) {
        warnedFailure = stop.error
        log.warn(`CheckCompatibility failed, ${count(items.length)} kept, will retry:`, stop.error)
      }
      requeue(items, stop.retryMs)
    } else if (stop.kind === 'hold') {
      // A hold's stack trace would only point into the SDK, so the line carries its message.
      log.error(`Client closed, ${count(items.length)} dropped while held:`, stop.error.message)
      safeOnError(stop.error, items)
    } else if (answered !== undefined) {
      log.error(`Client closed, ${count(items.length)} dropped after a send answered Unimplemented:`, answered)
      safeOnError(answered, items)
    } else {
      log.error(`Client closed, ${count(items.length)} dropped after CheckCompatibility failed:`, stop.error)
      safeOnError(stop.error, items)
    }
  }

  const drain = async (): Promise<void> => {
    queued = null
    const batch = buffer.splice(0, buffer.length)
    if (batch.length === 0) {
      retrying = false
      return
    }
    // Once closed, the gate decides on the answer it has, asking only if it has none.
    const verdict = closed ? await gate.final() : await gate.ready()
    if (verdict.kind !== 'run') {
      stopped(batch, verdict)
      return
    }
    let start = 0
    while (start < batch.length) {
      const end = chunkEnd(batch, start)
      const failed = await sendChunk(batch.slice(start, end))
      start = end
      if (!failed) {
        continue
      }
      // Later chunks wait too: sent now, they would land ahead of the retry.
      const unsent = failed.unsent.concat(batch.slice(end))
      if (failed.stop) {
        stopped(unsent, failed.stop, failed.err)
      } else if (closed) {
        log.error(`Client closed, ${count(unsent.length)} dropped after transient error:`, failed.err)
        safeOnError(failed.err, unsent)
      } else {
        log.warn(`Transient error sending ${count(failed.unsent.length)}, will retry:`, failed.err)
        requeue(unsent, maxWaitMs)
      }
      return
    }
    retrying = false
  }

  const flush = (): Promise<void> => {
    clearTimer()
    queued ??= inflight.then(drain, drain)
    inflight = queued
    return queued
  }

  return {
    send: (item: T): void => {
      if (closed) {
        safeOnError(new Error('client is closed'), [item])
        return
      }
      if (buffer.length >= maxQueueSize) {
        const dropped = buffer.shift()
        if (dropped) {
          log.warn(`Queue full, dropping oldest ${names.one}`)
          safeOnError(new Error(`queue overflow: dropped oldest ${names.one}`), [dropped])
        }
      }
      buffer.push(item)
      if (buffer.length >= maxSize && !retrying) {
        void flush()
      } else {
        scheduleFlush()
      }
    },

    flush,

    close: async (): Promise<void> => {
      closed = true
      clearTimer()
      await flush()
      if (buffer.length > 0) {
        const undelivered = buffer.splice(0, buffer.length)
        safeOnError(new Error(`client closed with ${count(undelivered.length)} undelivered`), undelivered)
      }
    },
  }
}

export type BatchedTransport<T> = ReturnType<typeof createBatchedTransport<T>>
