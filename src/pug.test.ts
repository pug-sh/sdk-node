import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { describe, expect, it, vi } from 'vitest'
import { IncompatibleError, PugError } from './errors.js'
import { CheckCompatibilityResponseSchema, PackageStatus } from './gen/public/protocol/v1/protocol_pb.js'
import { type BatchCreateRequest, BatchCreateResponseSchema } from './gen/sdk/events/v1/events_pb.js'
import type { IdentifyRequest } from './gen/sdk/profiles/v1/profiles_pb.js'
import { ComplianceRequestStatus } from './gen/shared/profiles/v1/profiles_pb.js'
import { REQUIRES } from './protocol.generated.js'
import { type OnError, Pug } from './pug.js'
import type { RpcClients } from './rpc.js'
import { SDK_VERSION } from './version.js'

// endpoint is never dialed: no valid event is enqueued and the buffer is empty at close().
const newClient = () => new Pug({ apiKey: 'prv_test', endpoint: 'http://localhost:1' })

// A CheckCompatibility answer serving every package the SDK calls at the minor it needs, or at
// the minors given.
const serving = (minors: Record<string, number> = {}) =>
  create(CheckCompatibilityResponseSchema, {
    serverVersion: 'test',
    packages: Object.entries({ ...REQUIRES, ...minors }).map(([name, minor]) => ({
      name,
      minor,
      status: PackageStatus.SERVED,
    })),
  })

// A stand-in for the client's CheckCompatibility client.
const protocol = (minors: Record<string, number> = {}) => ({
  checkCompatibility: vi.fn(async () => serving(minors)),
})

// Swaps the identify queue for an array of what it would have been handed.
const queuedIdentifies = (pug: Pug): IdentifyRequest[] => {
  const queued: IdentifyRequest[] = []
  ;(pug as unknown as { identifyQueue: unknown }).identifyQueue = { send: (req: IdentifyRequest) => queued.push(req) }
  return queued
}

describe('Pug', () => {
  it('requires an apiKey', () => {
    // @ts-expect-error testing runtime guard
    expect(() => new Pug({ endpoint: 'http://localhost:1' })).toThrow(/apiKey/)
  })

  it('track() is throw-free on invalid distinctId', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    expect(() => pug.track('', 'my.custom', { a: 1 })).not.toThrow()
    expect(err).toHaveBeenCalled()
    err.mockRestore()
  })

  it('warns and drops track() after close()', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const pug = newClient()
    await pug.close()
    expect(() => pug.track('user_1', 'my.custom')).not.toThrow()
    expect(warn).toHaveBeenCalled()
    warn.mockRestore()
  })

  it('close() resolves on an empty buffer', async () => {
    await expect(newClient().close()).resolves.toBeUndefined()
  })

  it('rejects an apiKey that is not a private (prv_) key', () => {
    expect(() => new Pug({ apiKey: 'pub_test', endpoint: 'http://localhost:1' })).toThrow(/private key/)
  })

  it('identify() is throw-free and logs on invalid externalId', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    expect(() => pug.identify('')).not.toThrow()
    expect(err).toHaveBeenCalled()
    expect(queued).toHaveLength(0)
    err.mockRestore()
  })

  it('identify() validates client-side and drops without queueing', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    // anonymousId must match ^anon-; an invalid value fails protovalidate before it is queued.
    expect(() => pug.identify('user_1', undefined, { anonymousId: 'nope' })).not.toThrow()
    expect(err).toHaveBeenCalledWith(expect.stringContaining('Invalid identify request'))
    expect(queued).toHaveLength(0)
    err.mockRestore()
  })

  // protovalidate doesn't look inside traits, and a non-object would be sent as an empty Struct.
  it.each([['{"plan":"pro"}'], [['pro']], [new Date(0)]])('identify() drops traits %j', traits => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    // @ts-expect-error testing runtime guard
    expect(() => pug.identify('user_1', traits)).not.toThrow()
    expect(err).toHaveBeenCalledWith(expect.stringContaining('traits must be a plain object'))
    err.mockRestore()
  })

  it('identify() queues the request', () => {
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    pug.identify('user_1', { plan: 'pro' }, { anonymousId: 'anon-1', deviceId: 'device-1' })
    expect(queued).toEqual([
      expect.objectContaining({
        externalId: 'user_1',
        traits: { plan: 'pro' },
        anonymousId: 'anon-1',
        deviceId: 'device-1',
      }),
    ])
  })

  it('identify() queues a copy the caller can no longer change', () => {
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    const traits = { plan: 'free', limits: { seats: 1 } }
    pug.identify('user_1', traits)
    traits.plan = 'pro'
    traits.limits.seats = 5
    expect(queued[0]?.traits).toEqual({ plan: 'free', limits: { seats: 1 } })
  })

  it('identify() skips a trait holding NaN or Infinity and keeps the rest', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    pug.identify('user_1', { ratio: Number.NaN, stats: { max: Number.POSITIVE_INFINITY }, plan: 'pro' })
    expect(queued[0]?.traits).toEqual({ plan: 'pro' })
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('"ratio"'))
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('"stats"'))
    warn.mockRestore()
  })

  // NATS can't carry it, so it would fail every send of its batch.
  it('identify() drops an identify over 900 KiB without blocking smaller ones', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    pug.identify('user_big', { blob: 'x'.repeat(900 << 10) })
    pug.identify('user_small', { blob: 'x'.repeat(899 << 10) })
    expect(queued.map(req => req.externalId)).toEqual(['user_small'])
    expect(err).toHaveBeenCalledWith(expect.stringContaining('921600-byte limit'))
    err.mockRestore()
  })

  it('warns and drops identify() after close()', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
    const pug = newClient()
    await pug.close()
    expect(() => pug.identify('user_1')).not.toThrow()
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('identify() called after close()'))
    warn.mockRestore()
  })

  it('profiles.list() surfaces stream errors as PugError, not a raw ConnectError', async () => {
    const pug = newClient()
    // Inject a fake streaming client that throws as soon as iteration begins.
    ;(pug as unknown as { rpc: unknown }).rpc = {
      protocol: protocol(),
      profiles: {
        list: async function* () {
          throw new ConnectError('denied', Code.PermissionDenied)
        },
      },
    }
    let caught: unknown
    try {
      await pug.profiles.list().next()
    } catch (e) {
      caught = e
    }
    expect(caught).toBeInstanceOf(PugError)
    expect((caught as PugError).code).toBe(Code.PermissionDenied)
  })

  it('track() carries options through to the event', () => {
    const pug = newClient()
    const sent: { autoProperties: Record<string, { value: { value: unknown } }>; occurTime: unknown }[] = []
    ;(pug as unknown as { eventQueue: unknown }).eventQueue = { send: (e: never) => sent.push(e) }

    pug.track('user_1', 'my.custom', undefined, { timestamp: 0, location: { country: 'DE' } })

    expect(sent).toHaveLength(1)
    expect(sent[0]?.autoProperties.$country.value.value).toBe('DE')
    expect(sent[0]?.occurTime).toMatchObject({ seconds: 0n })
  })

  it.each(['cookieless-', 'crawler-'])("track() drops a distinctId with the reserved '%s' prefix", prefix => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const sent: unknown[] = []
    ;(pug as unknown as { eventQueue: unknown }).eventQueue = { send: (e: never) => sent.push(e) }
    pug.track(`${prefix}abc`, 'my.custom')
    expect(sent).toHaveLength(0)
    expect(err).toHaveBeenCalledWith(expect.any(String), expect.stringContaining(`reserved '${prefix}' prefix`))
    err.mockRestore()
  })

  it('track() drops an event over 900 KiB without blocking smaller ones', () => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const sent: { distinctId: string }[] = []
    ;(pug as unknown as { eventQueue: unknown }).eventQueue = { send: (e: never) => sent.push(e) }
    const props = (count: number) =>
      Object.fromEntries(Array.from({ length: count }, (_, i) => [`p${i}`, 'x'.repeat(1000)]))
    pug.track('user_1', 'my.custom', props(908)) // about 921,700 bytes
    pug.track('user_2', 'my.custom', props(907)) // about 920,700 bytes
    expect(sent.map(e => e.distinctId)).toEqual(['user_2'])
    expect(err).toHaveBeenCalledWith(expect.stringContaining('921600-byte limit'))
    err.mockRestore()
  })

  it.each(['cookieless-', 'crawler-'])("identify() rejects an externalId with the reserved '%s' prefix", prefix => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const pug = newClient()
    const queued = queuedIdentifies(pug)
    pug.identify(`${prefix}abc`)
    expect(queued).toHaveLength(0)
    expect(err).toHaveBeenCalledWith(expect.stringContaining(`reserved '${prefix}' prefix`))
    err.mockRestore()
  })

  it('passes reads through to the RPC', async () => {
    const pug = newClient()
    const getProfileSessions = vi.fn(async () => ({ sessions: [] }))
    const get = vi.fn(async () => ({ profile: { id: 'p1' } }))
    const erasure = { requestId: 'r1', status: ComplianceRequestStatus.PENDING }
    const del = vi.fn(async () => erasure)
    ;(pug as unknown as { rpc: unknown }).rpc = {
      protocol: protocol(),
      activity: { getProfileSessions },
      profiles: { get, delete: del },
    }
    await expect(pug.activity.profileSessions({ distinctId: 'p1', includeBots: true })).resolves.toEqual({
      sessions: [],
    })
    await expect(pug.profiles.get('p1', { includeBots: true })).resolves.toEqual({ id: 'p1' })
    await expect(pug.profiles.delete('p1')).resolves.toEqual(erasure)
    expect(getProfileSessions).toHaveBeenCalledWith({ distinctId: 'p1', includeBots: true })
    expect(get).toHaveBeenCalledWith({ id: 'p1', includeBots: true })
    expect(del).toHaveBeenCalledWith({ id: 'p1' })
  })

  it('the first check waits for the first send', async () => {
    vi.useFakeTimers()
    try {
      const pug = new Pug({ apiKey: 'prv_test', endpoint: 'http://localhost:1', batch: { maxWaitMs: 50 } })
      const rpc = (pug as unknown as { rpc: RpcClients }).rpc
      const calls: string[] = []
      Object.assign(rpc.protocol, {
        checkCompatibility: async () => {
          calls.push('CheckCompatibility')
          return serving()
        },
      })
      Object.assign(rpc.events, {
        batchCreate: async (req: BatchCreateRequest) => {
          calls.push('BatchCreate')
          return create(BatchCreateResponseSchema, { accepted: req.events.length })
        },
      })
      pug.track('user_1', 'my.custom')
      await vi.advanceTimersByTimeAsync(49)
      expect(calls).toEqual([])
      await vi.advanceTimersByTimeAsync(1)
      expect(calls).toEqual(['CheckCompatibility', 'BatchCreate'])
      await pug.close()
    } finally {
      vi.useRealTimers()
    }
  })

  it('reads fail at once while their package holds', async () => {
    const pug = newClient()
    const query = vi.fn()
    const get = vi.fn(async () => ({ profile: { id: 'p1' } }))
    ;(pug as unknown as { rpc: unknown }).rpc = {
      protocol: protocol({ 'shared.insights.v1': 0 }),
      insights: { query },
      profiles: { get },
    }
    const err = await pug.insights.query({}).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(IncompatibleError)
    expect(err).toMatchObject({
      code: Code.Unimplemented,
      message: `this server serves shared.insights.v1 minor 0, and sdk-node ${SDK_VERSION} needs minor 1 or later. https://compat.pugs.dev/#sdk-node`,
    })
    expect(query).not.toHaveBeenCalled()
    await expect(pug.profiles.get('p1')).resolves.toEqual({ id: 'p1' })
  })

  it("a read fails with the call's own error", async () => {
    const pug = newClient()
    const checkCompatibility = vi.fn(async () => {
      throw new ConnectError('the server is down', Code.Unavailable)
    })
    const query = vi.fn()
    ;(pug as unknown as { rpc: unknown }).rpc = { protocol: { checkCompatibility }, insights: { query } }
    const err = await pug.insights.query({}).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(PugError)
    expect(err).not.toBeInstanceOf(IncompatibleError)
    expect(err).toMatchObject({ code: Code.Unavailable })
    // With no answer, a read asks again even during the backoff.
    await expect(pug.insights.query({})).rejects.toMatchObject({ code: Code.Unavailable })
    expect(checkCompatibility).toHaveBeenCalledTimes(2)
    expect(query).not.toHaveBeenCalled()
  })

  it('list checks the gate first', async () => {
    const pug = newClient()
    const list = vi.fn()
    ;(pug as unknown as { rpc: unknown }).rpc = { protocol: protocol({ 'shared.profiles.v1': 0 }), profiles: { list } }
    await expect(pug.profiles.list().next()).rejects.toBeInstanceOf(IncompatibleError)
    expect(list).not.toHaveBeenCalled()
  })

  it.each([
    ['events', 'sdk.events.v1'],
    ['identifies', 'sdk.profiles.v1'],
  ] as const)('close reports held %s to onError', async (queue, pkg) => {
    const err = vi.spyOn(console, 'error').mockImplementation(() => {})
    const onError = vi.fn<OnError>()
    const pug = new Pug({ apiKey: 'prv_test', endpoint: 'http://localhost:1', onError })
    ;(pug as unknown as { rpc: unknown }).rpc = { protocol: protocol({ [pkg]: 0 }) }
    for (const id of ['user_1', 'user_2']) {
      if (queue === 'events') {
        pug.track(id, 'my.custom')
      } else {
        pug.identify(id)
      }
    }
    await pug.close()
    expect(onError).toHaveBeenCalledTimes(1)
    const [reason, lost] = onError.mock.calls[0] ?? []
    expect(reason).toBeInstanceOf(IncompatibleError)
    expect(lost?.events.map(e => e.distinctId)).toEqual(queue === 'events' ? ['user_1', 'user_2'] : [])
    expect(lost?.identifies.map(r => r.externalId)).toEqual(queue === 'identifies' ? ['user_1', 'user_2'] : [])
    err.mockRestore()
  })

  it('close ends a check still in flight', async () => {
    const pug = newClient()
    let signal: AbortSignal | undefined
    const checkCompatibility = vi.fn(
      (_req: unknown, opts: { signal: AbortSignal }) =>
        new Promise((_, reject) => {
          signal = opts.signal
          opts.signal.addEventListener('abort', () => reject(new ConnectError('aborted', Code.Canceled)))
        }),
    )
    ;(pug as unknown as { rpc: unknown }).rpc = { protocol: { checkCompatibility }, profiles: { get: vi.fn() } }
    const reading = pug.profiles.get('p1').catch((e: unknown) => e)
    expect(signal?.aborted).toBe(false)
    await pug.close()
    expect(signal?.aborted).toBe(true)
    expect(await reading).toMatchObject({ code: Code.Canceled })
  })

  it('reads work after close', async () => {
    const pug = newClient()
    await pug.close()
    const get = vi.fn(async () => ({ profile: { id: 'p1' } }))
    ;(pug as unknown as { rpc: unknown }).rpc = { protocol: protocol(), profiles: { get } }
    await expect(pug.profiles.get('p1')).resolves.toEqual({ id: 'p1' })
  })
})
