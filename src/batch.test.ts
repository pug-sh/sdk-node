import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from 'vitest'
import {
  createBatchedTransport,
  IDENTIFY_NAMES,
  PartialSendError,
  RefusedError,
  resolveBatchConfig,
  type Sink,
} from './batch.js'
import { IncompatibleError } from './errors.js'
import { type CheckFn, Gate, type QueueGate } from './gate.js'
import {
  type CheckCompatibilityResponse,
  CheckCompatibilityResponseSchema,
  PackageStatus,
} from './gen/public/protocol/v1/protocol_pb.js'

// biome-ignore lint: tests use opaque stand-in events
const ev = (id: number) => ({ id }) as any

/** A gate that lets everything through, for the tests about batching alone. */
const openGate = (): QueueGate => ({
  ready: async () => ({ kind: 'run' }),
  recheck: async () => ({ kind: 'run' }),
  final: async () => ({ kind: 'run' }),
})

function setup(
  opts: {
    send?: Sink<unknown>['sendBatch']
    config?: Partial<{ maxSize: number; maxWaitMs: number; maxQueueSize: number }>
  } = {},
) {
  const sent: unknown[][] = []
  const errors: { err: unknown; events: unknown[] }[] = []
  const sink: Sink<unknown> = {
    sendBatch:
      opts.send ??
      (async b => {
        sent.push(b)
      }),
  }
  const t = createBatchedTransport(
    sink,
    opts.config ?? { maxSize: 3, maxWaitMs: 10_000, maxQueueSize: 5 },
    (err, events) => errors.push({ err, events }),
    { gate: openGate() },
  )
  return { t, sent, errors }
}

describe('createBatchedTransport', () => {
  it('flushes when maxSize is reached', async () => {
    const { t, sent } = setup()
    t.send(ev(1))
    t.send(ev(2))
    expect(sent).toHaveLength(0)
    t.send(ev(3))
    await t.flush()
    expect(sent).toEqual([[ev(1), ev(2), ev(3)]])
  })

  it('flush() sends the current buffer', async () => {
    const { t, sent } = setup()
    t.send(ev(1))
    await t.flush()
    expect(sent).toEqual([[ev(1)]])
  })

  it('dead-letters permanent (non-Connect) errors via onError', async () => {
    const { t, errors } = setup({
      send: async () => {
        throw new Error('boom')
      },
    })
    t.send(ev(1))
    await t.flush()
    expect(errors).toHaveLength(1)
    expect(errors[0].events).toEqual([ev(1)])
  })

  it('retries transient errors (events stay queued)', async () => {
    let calls = 0
    const sent: unknown[][] = []
    const sink: Sink<unknown> = {
      sendBatch: async b => {
        calls++
        if (calls === 1) {
          throw new ConnectError('unavailable', Code.Unavailable)
        }
        sent.push(b)
      },
    }
    const errors: unknown[] = []
    const t = createBatchedTransport(sink, { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 5 }, e => errors.push(e), {
      gate: openGate(),
    })
    t.send(ev(1))
    await t.flush() // attempt 1 fails transiently and is re-queued
    expect(sent).toHaveLength(0)
    expect(errors).toHaveLength(0)
    await t.flush() // attempt 2 succeeds
    expect(sent).toEqual([[ev(1)]])
  })

  it('drops oldest on overflow and reports it', async () => {
    const { t, errors } = setup({ config: { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 2 } })
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3)) // overflows, dropping ev(1)
    expect(errors[0].events).toEqual([ev(1)])
  })

  it('close() drains and rejects further sends', async () => {
    const { t, sent, errors } = setup()
    t.send(ev(1))
    await t.close()
    expect(sent).toEqual([[ev(1)]])
    t.send(ev(2))
    expect(errors.at(-1)?.events).toEqual([ev(2)])
  })

  it('flushes on the maxWaitMs interval', async () => {
    vi.useFakeTimers()
    try {
      const sent: unknown[][] = []
      const sink: Sink<unknown> = {
        sendBatch: async b => {
          sent.push(b as unknown[])
        },
      }
      const t = createBatchedTransport(sink, { maxSize: 99, maxWaitMs: 50, maxQueueSize: 99 }, () => {}, {
        gate: openGate(),
      })
      t.send(ev(1))
      expect(sent).toHaveLength(0) // below maxSize: waiting on the timer
      await vi.advanceTimersByTimeAsync(50)
      expect(sent).toEqual([[ev(1)]])
    } finally {
      vi.useRealTimers()
    }
  })

  it('splits a buffer larger than maxSize into <= maxSize chunks', async () => {
    let attempt = 0
    const sent: unknown[][] = []
    const sink: Sink<unknown> = {
      sendBatch: async b => {
        attempt++
        if (attempt === 1) {
          throw new ConnectError('unavailable', Code.Unavailable) // transient, so [1,2] is re-queued
        }
        sent.push(b as unknown[])
      },
    }
    const t = createBatchedTransport(sink, { maxSize: 2, maxWaitMs: 10_000, maxQueueSize: 99 }, () => {}, {
      gate: openGate(),
    })
    t.send(ev(1))
    t.send(ev(2)) // reaches maxSize, so it flushes, fails transiently, and [1,2] is re-queued
    await new Promise(r => setTimeout(r, 0)) // let the failed attempt settle
    t.send(ev(3)) // the buffer is now [1,2,3], which the flush splits into [1,2] and [3]
    await t.flush()
    expect(sent).toEqual([[ev(1), ev(2)], [ev(3)]])
  })

  it('clamps an invalid maxSize to the default and warns', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const { t, sent } = setup({ config: { maxSize: 0, maxWaitMs: 10_000, maxQueueSize: 5 } })
    t.send(ev(1)) // maxSize fell back to default 100, so a single event does not auto-flush
    expect(sent).toHaveLength(0)
    await t.flush()
    expect(sent).toEqual([[ev(1)]])
    expect(warn).toHaveBeenCalled()
    warn.mockRestore()
  })

  it('dead-letters (does not re-queue) a transient failure during close()', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const errors: { events: unknown[] }[] = []
    const sink: Sink<unknown> = {
      sendBatch: async () => {
        throw new ConnectError('unavailable', Code.Unavailable)
      },
    }
    const t = createBatchedTransport(
      sink,
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 5 },
      (_e, events) => errors.push({ events }),
      { gate: openGate() },
    )
    t.send(ev(1))
    await t.close() // once closed, a transient failure takes the dead-letter branch, not the retry branch
    expect(errors).toHaveLength(1)
    expect(errors[0].events).toEqual([ev(1)])
    err.mockRestore()
  })

  it('stops at a chunk that fails transiently, keeping it and the chunks after it queued in order', async () => {
    let failing = true
    const attempts: unknown[][] = []
    const sink: Sink<unknown> = {
      sendBatch: async b => {
        attempts.push(b)
        if (failing) {
          throw new ConnectError('unavailable', Code.Unavailable)
        }
      },
    }
    const t = createBatchedTransport(sink, { maxSize: 2, maxWaitMs: 10_000, maxQueueSize: 99 }, () => {}, {
      gate: openGate(),
    })
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3))
    await t.flush()
    expect(attempts).toEqual([[ev(1), ev(2)]])
    failing = false
    await t.flush()
    expect(attempts.slice(1)).toEqual([[ev(1), ev(2)], [ev(3)]])
  })

  it('runs one flush at a time, so a retry goes out ahead of newer items', async () => {
    const hung: (() => void)[] = []
    const sent: unknown[][] = []
    const sink: Sink<unknown> = {
      sendBatch: async b => {
        if (hung.length === 0) {
          await new Promise<void>(resolve => hung.push(resolve))
          throw new ConnectError('unavailable', Code.Unavailable)
        }
        sent.push(b)
      },
    }
    const t = createBatchedTransport(sink, { maxSize: 2, maxWaitMs: 10_000, maxQueueSize: 99 }, () => {}, {
      gate: openGate(),
    })
    t.send(ev(1))
    t.send(ev(2))
    await new Promise(r => setTimeout(r, 0))
    expect(hung).toHaveLength(1)
    t.send(ev(3))
    t.send(ev(4))
    await new Promise(r => setTimeout(r, 0))
    expect(hung).toHaveLength(1)
    expect(sent).toHaveLength(0)
    hung[0]?.()
    await t.flush()
    expect(sent).toEqual([
      [ev(1), ev(2)],
      [ev(3), ev(4)],
    ])
  })

  it('contains a throwing onError callback instead of propagating it', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const sink: Sink<unknown> = { sendBatch: async () => {} }
    const t = createBatchedTransport(
      sink,
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 1 },
      () => {
        throw new Error('callback boom')
      },
      { gate: openGate() },
    )
    t.send(ev(1))
    expect(() => t.send(ev(2))).not.toThrow() // overflow fires onError, which throws; must be contained
    err.mockRestore()
  })

  it('contains an async onError callback that rejects', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const boom = new Error('callback boom')
    const sink: Sink<unknown> = { sendBatch: async () => {} }
    const t = createBatchedTransport(
      sink,
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 1 },
      async () => {
        throw boom
      },
      { gate: openGate() },
    )
    t.send(ev(1))
    t.send(ev(2))
    await Promise.resolve()
    expect(err).toHaveBeenCalledWith('[Pug SDK] onError callback threw; 1 event may be lost:', boom)
    err.mockRestore()
  })

  it('retries only what a partial send left unsent', async () => {
    let calls = 0
    const { t, sent, errors } = setup({
      config: { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 },
      send: async b => {
        calls++
        if (calls === 1) {
          throw new PartialSendError(2, new ConnectError('unavailable', Code.Unavailable))
        }
        sent.push(b)
      },
    })
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3))
    await t.flush() // ev(1) and ev(2) delivered before the failure; ev(3) is re-queued
    await t.flush()
    expect(sent).toEqual([[ev(3)]])
    expect(errors).toHaveLength(0)
  })

  it('dead-letters only what a partial send left undelivered, with the underlying error', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const refused = new ConnectError('bad', Code.InvalidArgument)
    const { t, errors } = setup({
      config: { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 },
      send: async () => {
        throw new PartialSendError(1, refused)
      },
    })
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3))
    await t.flush()
    expect(errors).toEqual([{ err: refused, events: [ev(2), ev(3)] }])
    err.mockRestore()
  })

  it('dead-letters only the items a sink says the server refused, and does not retry', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const refused = new RefusedError([1], 'refused')
    const send = vi.fn(async () => {
      throw refused
    })
    const { t, errors } = setup({ config: { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 }, send })
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3))
    await t.flush()
    await t.flush()
    expect(send).toHaveBeenCalledTimes(1)
    expect(errors).toEqual([{ err: refused, events: [ev(2)] }])
    expect(err).toHaveBeenCalledWith('[Pug SDK] Permanent error, 1 event dropped (will NOT retry):', 'refused')
    err.mockRestore()
  })

  it('keeps sending the chunks after one the server partly refused', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const sent: unknown[][] = []
    const { t, errors } = setup({
      config: { maxSize: 2, maxWaitMs: 10_000, maxQueueSize: 99 },
      send: async b => {
        sent.push(b)
        if (sent.length === 1) {
          throw new RefusedError([1], 'refused')
        }
      },
    })
    for (let i = 1; i <= 5; i++) {
      t.send(ev(i))
    }
    await t.close()
    expect(sent).toEqual([[ev(1), ev(2)], [ev(3), ev(4)], [ev(5)]])
    expect(errors).toEqual([{ err: expect.any(RefusedError), events: [ev(2)] }])
    err.mockRestore()
  })

  it('cuts a request before its items pass maxBytes', async () => {
    const sent: unknown[][] = []
    const t = createBatchedTransport<{ id: number; size: number }>(
      { sendBatch: async b => sent.push(b) },
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 },
      () => {},
      { gate: openGate(), sizeOf: item => item.size, maxBytes: 4 << 20 },
    )
    const items = [
      { id: 1, size: 3 << 20 },
      { id: 2, size: 1 << 20 }, // exactly 4 MiB with the first: still one request
      { id: 3, size: 1 },
      { id: 4, size: 2 << 20 },
    ]
    for (const item of items) {
      t.send(item)
    }
    await t.flush()
    expect(sent).toEqual([items.slice(0, 2), items.slice(2)])
  })

  it('names what it carries in its logs', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const t = createBatchedTransport(
      {
        sendBatch: async () => {
          throw new ConnectError('bad', Code.InvalidArgument)
        },
      },
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 },
      () => {},
      { gate: openGate(), names: IDENTIFY_NAMES },
    )
    t.send(ev(1))
    t.send(ev(2))
    await t.flush()
    expect(err).toHaveBeenCalledWith(expect.stringContaining('2 identifies dropped'), expect.any(ConnectError))
    err.mockRestore()
  })

  it('resolves a resolved config without warning again', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const cfg = resolveBatchConfig({ maxSize: 5000, maxWaitMs: -1 })
    expect(cfg).toEqual({ maxSize: 1000, maxWaitMs: 5000, maxQueueSize: 10_000 })
    expect(warn).toHaveBeenCalledTimes(2)
    createBatchedTransport({ sendBatch: async () => {} }, cfg, undefined, { gate: openGate() })
    expect(warn).toHaveBeenCalledTimes(2)
    warn.mockRestore()
  })

  it('sends an item bigger than maxBytes on its own', async () => {
    const sent: unknown[][] = []
    const t = createBatchedTransport<{ id: number; size: number }>(
      { sendBatch: async b => sent.push(b) },
      { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 99 },
      () => {},
      { gate: openGate(), sizeOf: item => item.size, maxBytes: 10 },
    )
    const items = [
      { id: 1, size: 15 },
      { id: 2, size: 1 },
      { id: 3, size: 15 },
    ]
    for (const item of items) {
      t.send(item)
    }
    await t.flush()
    expect(sent).toEqual(items.map(item => [item]))
  })

  it('close() waits for a request already in flight', async () => {
    const hung: (() => void)[] = []
    const sent: unknown[][] = []
    const { t } = setup({
      config: { maxSize: 1, maxWaitMs: 10_000, maxQueueSize: 99 },
      send: async b => {
        await new Promise<void>(resolve => hung.push(resolve))
        sent.push(b)
      },
    })
    t.send(ev(1))
    await new Promise(r => setTimeout(r, 0))
    expect(hung).toHaveLength(1)
    let closed = false
    const closing = t.close().then(() => {
      closed = true
    })
    await new Promise(r => setTimeout(r, 0))
    expect(closed).toBe(false)
    hung[0]?.()
    await closing
    expect(sent).toEqual([[ev(1)]])
  })

  it('on close, reports what a transient error left unsent instead of sending the rest', async () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const down = new ConnectError('down', Code.Unavailable)
    const attempts: unknown[][] = []
    const { t, errors } = setup({
      config: { maxSize: 2, maxWaitMs: 10_000, maxQueueSize: 99 },
      send: async b => {
        attempts.push(b)
        throw new PartialSendError(1, down)
      },
    })
    for (let i = 1; i <= 4; i++) {
      t.send(ev(i))
    }
    await t.close()
    expect(attempts).toEqual([[ev(1), ev(2)]])
    expect(errors).toEqual([{ err: down, events: [ev(2), ev(3), ev(4)] }])
    err.mockRestore()
  })

  it('retries a transient failure after maxWaitMs, with no new items to trigger it', async () => {
    vi.useFakeTimers()
    try {
      let calls = 0
      const sent: unknown[][] = []
      const { t } = setup({
        config: { maxSize: 99, maxWaitMs: 50, maxQueueSize: 99 },
        send: async b => {
          calls++
          if (calls === 1) {
            throw new ConnectError('unavailable', Code.Unavailable)
          }
          sent.push(b)
        },
      })
      t.send(ev(1))
      await t.flush()
      expect(sent).toHaveLength(0)
      await vi.advanceTimersByTimeAsync(50)
      expect(sent).toEqual([[ev(1)]])
    } finally {
      vi.useRealTimers()
    }
  })

  it('waits maxWaitMs before retrying, even when new items reach maxSize', async () => {
    vi.useFakeTimers()
    try {
      let failing = true
      const attempts: unknown[][] = []
      const { t } = setup({
        config: { maxSize: 2, maxWaitMs: 50, maxQueueSize: 99 },
        send: async b => {
          attempts.push(b)
          if (failing) {
            throw new ConnectError('unavailable', Code.Unavailable)
          }
        },
      })
      t.send(ev(1))
      t.send(ev(2))
      await t.flush()
      failing = false
      t.send(ev(3))
      t.send(ev(4))
      await vi.advanceTimersByTimeAsync(10)
      expect(attempts).toHaveLength(1)
      await vi.advanceTimersByTimeAsync(50)
      expect(attempts.slice(1)).toEqual([
        [ev(1), ev(2)],
        [ev(3), ev(4)],
      ])
    } finally {
      vi.useRealTimers()
    }
  })

  it('keeps a re-queue within maxQueueSize, reporting the oldest as overflow', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const hung: (() => void)[] = []
    const sent: unknown[][] = []
    const { t, errors } = setup({
      config: { maxSize: 99, maxWaitMs: 10_000, maxQueueSize: 3 },
      send: async b => {
        if (hung.length === 0) {
          await new Promise<void>(resolve => hung.push(resolve))
          throw new ConnectError('unavailable', Code.Unavailable)
        }
        sent.push(b)
      },
    })
    t.send(ev(1))
    t.send(ev(2))
    const draining = t.flush()
    await new Promise(r => setTimeout(r, 0))
    t.send(ev(3))
    t.send(ev(4))
    hung[0]?.()
    await draining
    expect(errors).toEqual([
      { err: expect.objectContaining({ message: 'queue overflow: dropped oldest 1 event' }), events: [ev(1)] },
    ])
    await t.flush()
    expect(sent).toEqual([[ev(2), ev(3), ev(4)]])
    warn.mockRestore()
  })

  it('re-queues a backlog too big to spread into a call', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    let failing = true
    let delivered = 0
    const { t, errors } = setup({
      config: { maxSize: 1000, maxWaitMs: 10_000, maxQueueSize: 300_000 },
      send: async b => {
        if (failing) {
          throw new ConnectError('unavailable', Code.Unavailable)
        }
        delivered += b.length
      },
    })
    for (let i = 0; i < 300_000; i++) {
      t.send(ev(i))
    }
    await t.flush()
    failing = false
    await t.flush()
    expect(delivered).toBe(300_000)
    expect(errors).toHaveLength(0)
    warn.mockRestore()
  })
})

const EVENTS = 'sdk.events.v1'
const IDENTIFY = 'sdk.profiles.v1'
const MIN = 60_000

/** An answer serving both packages at minor, where the SDK needs 2. */
const serving = (minor: number) =>
  create(CheckCompatibilityResponseSchema, {
    serverVersion: '1.0.0',
    packages: [
      { name: EVENTS, minor, status: PackageStatus.SERVED },
      { name: IDENTIFY, minor, status: PackageStatus.SERVED },
    ],
  })

const unimplemented = () => new ConnectError('404 Not Found', Code.Unimplemented)

/** A CheckCompatibility server whose answer can change between calls. It serves minor 2 until told otherwise. */
const server = () => {
  let reply = async (): Promise<CheckCompatibilityResponse> => serving(2)
  const s = {
    calls: 0,
    check: (() => {
      s.calls++
      return reply()
    }) as CheckFn,
    serve: (minor: number) => {
      reply = async () => serving(minor)
    },
    /** Each call fails with an error of its own, as each real call does. */
    fail: () => {
      reply = async () => {
        throw new ConnectError('the server is down', Code.Unavailable)
      }
    },
    unimplemented: () => {
      reply = async () => {
        throw unimplemented()
      }
    },
    /** Each call hangs until 10 s pass, then fails as the client's request timeout does. */
    hang: () => {
      reply = () =>
        new Promise((_, reject) =>
          setTimeout(() => reject(new ConnectError('the operation timed out', Code.DeadlineExceeded)), 10_000),
        )
    },
  }
  return s
}

/** A transport for pkg behind a real gate asking s, retrying every 50 ms when nothing holds it. */
function gated(
  s: ReturnType<typeof server>,
  opts: { send?: Sink<unknown>['sendBatch']; maxQueueSize?: number; pkg?: string; chunk?: number } = {},
) {
  const sent: unknown[][] = []
  const errors: { err: unknown; events: unknown[] }[] = []
  const gate = new Gate({
    check: s.check,
    sdk: 'sdk-node',
    version: '0.2.0',
    requiredMinors: { [EVENTS]: 2, [IDENTIFY]: 2 },
    random: () => 0.5,
  })
  const maxQueueSize = opts.maxQueueSize ?? 99
  const identifies = opts.pkg === IDENTIFY
  const t = createBatchedTransport(
    {
      sendBatch:
        opts.send ??
        (async b => {
          sent.push(b)
        }),
    },
    { maxSize: 99, maxWaitMs: 50, maxQueueSize },
    (err, events) => errors.push({ err, events }),
    {
      gate: gate.queue(opts.pkg ?? EVENTS, identifies ? 'identifies' : 'events', maxQueueSize),
      names: identifies ? IDENTIFY_NAMES : undefined,
      // chunk splits a batch into requests of that many items, without a size trigger.
      sizeOf: opts.chunk === undefined ? undefined : () => 1,
      maxBytes: opts.chunk,
    },
  )
  return { t, sent, errors }
}

describe('createBatchedTransport on the CheckCompatibility gate', () => {
  let errorLog: MockInstance
  let warnLog: MockInstance
  let infoLog: MockInstance
  const lines = (spy: MockInstance) => spy.mock.calls.map(call => call[0])

  beforeEach(() => {
    vi.useFakeTimers()
    errorLog = vi.spyOn(console, 'error').mockImplementation(() => {})
    warnLog = vi.spyOn(console, 'warn').mockImplementation(() => {})
    infoLog = vi.spyOn(console, 'info').mockImplementation(() => {})
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('holds while the server is behind', async () => {
    const s = server()
    s.serve(1)
    const { t, sent, errors } = gated(s)
    t.send(ev(1))
    t.send(ev(2))
    t.send(ev(3))
    await t.flush()
    expect(sent).toEqual([])
    expect(lines(errorLog)).toEqual([
      '[Pug SDK] holding events: this server serves sdk.events.v1 minor 1, and sdk-node 0.2.0 needs minor 2 or' +
        ' later. They are kept (up to 99) and sent once the server is upgraded. https://compat.pugs.dev/#sdk-node',
    ])

    s.serve(2)
    await vi.advanceTimersByTimeAsync(6 * MIN)
    expect(sent).toEqual([[ev(1), ev(2), ev(3)]])
    expect(errors).toEqual([])
    expect(errorLog).toHaveBeenCalledTimes(1)
    expect(lines(infoLog)).toEqual(['[Pug SDK] the server now serves sdk.events.v1 minor 2; sending held events.'])
  })

  it('holds against a server without CheckCompatibility', async () => {
    const s = server()
    s.unimplemented()
    const { t, sent, errors } = gated(s)
    t.send(ev(1))
    await t.flush()
    await vi.advanceTimersByTimeAsync(30 * MIN)
    expect(sent).toEqual([])
    expect(errors).toEqual([])
    // Once at the flush, then every 5 minutes.
    expect(s.calls).toBe(7)
    expect(lines(errorLog)).toEqual([
      "[Pug SDK] holding events: this server doesn't answer CheckCompatibility, so it is older than sdk-node 0.2.0" +
        ' supports. They are kept (up to 99) and sent once the server is upgraded. https://compat.pugs.dev/#sdk-node',
    ])
  })

  it('waits out CheckCompatibility failures', async () => {
    const s = server()
    s.fail()
    const { t, sent, errors } = gated(s)
    t.send(ev(1))
    await t.flush()
    // A flush during the backoff asks nothing and warns about the same failure again.
    await t.flush()
    expect(s.calls).toBe(1)
    await vi.advanceTimersByTimeAsync(5000)
    await vi.advanceTimersByTimeAsync(10_000)
    expect(s.calls).toBe(3)
    expect(sent).toEqual([])

    s.serve(2)
    await vi.advanceTimersByTimeAsync(20_000 - 1)
    expect(sent).toEqual([])
    await vi.advanceTimersByTimeAsync(1)
    expect(sent).toEqual([[ev(1)]])
    expect(s.calls).toBe(4)
    expect(errors).toEqual([])
    expect(lines(warnLog)).toEqual(Array(3).fill('[Pug SDK] CheckCompatibility failed, 1 event kept, will retry:'))
    expect(new Set(warnLog.mock.calls.map(call => call[1])).size).toBe(3)
  })

  it('overflows while held as before', async () => {
    const s = server()
    s.serve(1)
    const { t, sent, errors } = gated(s, { maxQueueSize: 3 })
    for (let i = 1; i <= 3; i++) {
      t.send(ev(i))
    }
    await t.flush()
    t.send(ev(4))
    t.send(ev(5))
    expect(errors).toEqual([
      { err: expect.objectContaining({ message: 'queue overflow: dropped oldest event' }), events: [ev(1)] },
      { err: expect.objectContaining({ message: 'queue overflow: dropped oldest event' }), events: [ev(2)] },
    ])

    s.serve(2)
    await vi.advanceTimersByTimeAsync(5 * MIN)
    expect(sent).toEqual([[ev(3), ev(4), ev(5)]])
  })

  it('close reports held items', async () => {
    const s = server()
    s.serve(1)
    const { t, sent, errors } = gated(s)
    for (let i = 1; i <= 3; i++) {
      t.send(ev(i))
    }
    await t.flush()
    await t.close()
    expect(sent).toEqual([])
    expect(s.calls).toBe(1)
    expect(errors).toEqual([{ err: expect.any(IncompatibleError), events: [ev(1), ev(2), ev(3)] }])
    expect(errorLog.mock.calls.at(-1)).toEqual([
      '[Pug SDK] Client closed, 3 events dropped while held:',
      'this server serves sdk.events.v1 minor 1, and sdk-node 0.2.0 needs minor 2 or later. https://compat.pugs.dev/#sdk-node',
    ])
  })

  it('close asks once with no answer', async () => {
    const s = server()
    s.hang()
    const { t, sent, errors } = gated(s)
    t.send(ev(1))
    let closed = false
    const closing = t.close().then(() => {
      closed = true
    })
    await vi.advanceTimersByTimeAsync(10_000 - 1)
    expect(closed).toBe(false)
    await vi.advanceTimersByTimeAsync(1)
    await closing
    expect(s.calls).toBe(1)
    expect(sent).toEqual([])
    expect(errors).toEqual([{ err: expect.objectContaining({ code: Code.DeadlineExceeded }), events: [ev(1)] }])
    expect(lines(errorLog)).toEqual(['[Pug SDK] Client closed, 1 event dropped after CheckCompatibility failed:'])
  })

  it('close during a failure backoff asks once', async () => {
    const s = server()
    s.fail()
    const { t, sent, errors } = gated(s)
    t.send(ev(1))
    await t.flush()
    expect(s.calls).toBe(1)
    s.serve(2)
    // 5 s of backoff are left, and close() asks at once instead of waiting them out.
    await t.close()
    expect(s.calls).toBe(2)
    expect(sent).toEqual([[ev(1)]])
    expect(errors).toEqual([])
  })

  describe('a send answered Unimplemented re-checks', () => {
    it('a hold keeps the batch', async () => {
      const s = server()
      const sent: unknown[][] = []
      const { t, errors } = gated(s, {
        chunk: 2,
        send: async b => {
          if (s.calls === 1) {
            s.serve(1)
            throw unimplemented()
          }
          sent.push(b)
        },
      })
      t.send(ev(1))
      t.send(ev(2))
      t.send(ev(3))
      await t.flush()
      expect(s.calls).toBe(2)
      expect(errors).toEqual([])
      // The gate logged the hold, so there is no "Transient error" line.
      expect(warnLog).not.toHaveBeenCalled()
      expect(lines(errorLog)).toEqual([
        expect.stringContaining('holding events: this server serves sdk.events.v1 minor 1'),
      ])

      s.serve(2)
      await vi.advanceTimersByTimeAsync(5 * MIN)
      expect(sent).toEqual([[ev(1), ev(2)], [ev(3)]])
    })

    it('served drops it as today', async () => {
      const s = server()
      const answered = unimplemented()
      const { t, errors } = gated(s, {
        send: async () => {
          throw answered
        },
      })
      t.send(ev(1))
      await t.flush()
      expect(s.calls).toBe(2)
      expect(errors).toEqual([{ err: answered, events: [ev(1)] }])
      expect(errorLog).toHaveBeenCalledWith('[Pug SDK] Permanent error, 1 event dropped (will NOT retry):', answered)
    })

    it('a batch answered unimplemented whose re-ask fails is kept', async () => {
      const s = server()
      const sends: unknown[][] = []
      const { t, errors } = gated(s, {
        send: async b => {
          sends.push(b)
          if (sends.length === 1) {
            s.fail()
            throw unimplemented()
          }
        },
      })
      t.send(ev(1))
      await t.flush()
      expect(s.calls).toBe(2)
      expect(errors).toEqual([])
      expect(lines(warnLog)).toEqual(['[Pug SDK] CheckCompatibility failed, 1 event kept, will retry:'])

      await vi.advanceTimersByTimeAsync(5000 - 1)
      expect(sends).toHaveLength(1)
      await vi.advanceTimersByTimeAsync(1)
      expect(sends).toEqual([[ev(1)], [ev(1)]])
      expect(errors).toEqual([])
    })

    it('close during the re-ask reports the batch', async () => {
      const s = server()
      const answered = unimplemented()
      const { t, errors } = gated(s, {
        chunk: 2,
        send: async () => {
          s.hang()
          throw answered
        },
      })
      t.send(ev(1))
      t.send(ev(2))
      t.send(ev(3))
      void t.flush()
      await vi.advanceTimersByTimeAsync(1)
      expect(s.calls).toBe(2)
      const closing = t.close()
      await vi.advanceTimersByTimeAsync(10_000)
      await closing
      expect(errors).toEqual([{ err: answered, events: [ev(1), ev(2), ev(3)] }])
      expect(errorLog.mock.calls.at(-1)).toEqual([
        '[Pug SDK] Client closed, 3 events dropped after a send answered Unimplemented:',
        answered,
      ])
    })
  })

  it('a partial identify answered Unimplemented re-checks', async () => {
    const s = server()
    const sent: unknown[][] = []
    const { t, errors } = gated(s, {
      pkg: IDENTIFY,
      send: async b => {
        if (s.calls === 1) {
          s.serve(1)
          throw new PartialSendError(2, unimplemented())
        }
        sent.push(b)
      },
    })
    for (let i = 1; i <= 4; i++) {
      t.send(ev(i))
    }
    await t.flush()
    expect(errors).toEqual([])
    expect(lines(errorLog)).toEqual([expect.stringContaining('holding identifies: this server serves sdk.profiles.v1')])

    s.serve(2)
    await vi.advanceTimersByTimeAsync(5 * MIN)
    expect(sent).toEqual([[ev(3), ev(4)]])
  })

  it('an empty queue asks nothing', async () => {
    const s = server()
    const { t } = gated(s)
    await t.flush()
    await t.close()
    expect(s.calls).toBe(0)
  })

  it("a held queue's timer is unref'd", async () => {
    const s = server()
    s.serve(1)
    const timers = vi.spyOn(globalThis, 'setTimeout')
    const { t } = gated(s)
    t.send(ev(1))
    await t.flush()
    expect(timers.mock.calls.at(-1)?.[1]).toBe(5 * MIN)
    const held = timers.mock.results.at(-1)?.value as NodeJS.Timeout
    expect(held.hasRef()).toBe(false)
  })
})
