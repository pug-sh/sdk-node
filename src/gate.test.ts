import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from 'vitest'
import { IncompatibleError, PugError } from './errors.js'
import { type CheckFn, Gate } from './gate.js'
import {
  type CheckCompatibilityRequest,
  type CheckCompatibilityResponse,
  CheckCompatibilityResponseSchema,
  PackageStatus,
} from './gen/public/protocol/v1/protocol_pb.js'

const EVENTS = 'sdk.events.v1'
const IDENTIFY = 'sdk.profiles.v1'
const ACTIVITY = 'shared.activity.v1'
const REQUIRED = { [EVENTS]: 4, [IDENTIFY]: 2, [ACTIVITY]: 1, 'shared.insights.v1': 2 }
const MIN = 60_000

type Row = [name: string, minor: number, status?: PackageStatus, sunsetDate?: string]

/** A CheckCompatibility answer listing these packages, served unless a row says otherwise. */
const answer = (...rows: Row[]) =>
  create(CheckCompatibilityResponseSchema, {
    serverVersion: '1.0.0',
    packages: rows.map(([name, minor, status = PackageStatus.SERVED, sunsetDate = '']) => ({
      name,
      minor,
      status,
      sunsetDate,
    })),
  })

const deferred = <T>() => {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

/** A scripted CheckFn that records every call. Each call gets whatever was scripted last. */
const fake = () => {
  const calls: { req: CheckCompatibilityRequest; signal: AbortSignal }[] = []
  let next = (_signal: AbortSignal): Promise<CheckCompatibilityResponse> =>
    Promise.reject(new Error('nothing scripted'))
  const check: CheckFn = (req, signal) => {
    calls.push({ req, signal })
    return next(signal)
  }
  return {
    calls,
    check,
    serve: (res: CheckCompatibilityResponse) => {
      next = () => Promise.resolve(res)
    },
    fail: (err: unknown) => {
      next = () => Promise.reject(err)
    },
    throwNow: (err: unknown) => {
      next = () => {
        throw err
      }
    },
    /** Holds the next calls open until settled. An abort rejects them, as the real client does. */
    hang: () => {
      const call = deferred<CheckCompatibilityResponse>()
      next = signal => {
        signal.addEventListener('abort', () => call.reject(new ConnectError('the call was aborted', Code.Canceled)))
        return call.promise
      }
      return call
    },
  }
}
type Fake = ReturnType<typeof fake>

const config = (f: Fake, random = () => 0.5) => ({
  check: f.check,
  sdk: 'sdk-node',
  version: '0.2.0',
  requiredMinors: REQUIRED,
  random,
})

const down = () => new ConnectError('the server is down', Code.Unavailable)
const advance = (ms: number) => vi.setSystemTime(Date.now() + ms)
/** Lets every pending promise callback and the unhandled-rejection check run. */
const settle = () => new Promise(resolve => setImmediate(resolve))
/** Fails instead of waiting when the promise doesn't settle at once. */
const atOnce = <T>(promise: Promise<T>) =>
  Promise.race([
    promise,
    new Promise<never>((_, reject) => setTimeout(() => reject(new Error('it waited for the call')), 100)),
  ])

const NEEDS = 'and sdk-node 0.2.0 needs minor 4 or later'
const BEHIND = `this server serves sdk.events.v1 minor 3, ${NEEDS}`
const MISSING = `this server doesn't serve sdk.events.v1 yet, ${NEEDS}`
const NO_CHECK = "this server doesn't answer CheckCompatibility, so it is older than sdk-node 0.2.0 supports"
const REMOVED = 'this server no longer serves sdk.events.v1; upgrade sdk-node past 0.2.0'
const DISABLED = 'this server has sdk.events.v1 turned off'
const UNKNOWN = "this server marks sdk.events.v1 with a status sdk-node 0.2.0 doesn't know; upgrade sdk-node"
const SDK_LINK = 'https://compat.pugs.dev/#sdk-node'
const PKG_LINK = 'https://compat.pugs.dev/#sdk.events.v1'
const KEPT = ' They are kept (up to 10000) and sent once the server is upgraded.'

let errors: MockInstance
let warns: MockInstance
let infos: MockInstance
const lines = (spy: MockInstance) => spy.mock.calls.map(call => call[0])

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] })
  errors = vi.spyOn(console, 'error').mockImplementation(() => {})
  warns = vi.spyOn(console, 'warn').mockImplementation(() => {})
  infos = vi.spyOn(console, 'info').mockImplementation(() => {})
})

afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

describe('Gate', () => {
  it.each<[string, CheckCompatibilityResponse | Error, string | undefined]>([
    ['served at the needed minor', answer([EVENTS, 4]), undefined],
    ['served above it', answer([EVENTS, 5]), undefined],
    ['deprecated at it', answer([EVENTS, 4, PackageStatus.DEPRECATED, '2030-01-01']), undefined],
    ['served below it', answer([EVENTS, 3]), `${BEHIND}. ${SDK_LINK}`],
    ['deprecated below it', answer([EVENTS, 3, PackageStatus.DEPRECATED, '2030-01-01']), `${BEHIND}. ${SDK_LINK}`],
    ['not listed', answer([IDENTIFY, 2]), `${MISSING}. ${SDK_LINK}`],
    ['disabled', answer([EVENTS, 9, PackageStatus.DISABLED]), `${DISABLED}. ${PKG_LINK}`],
    ['removed', answer([EVENTS, 9, PackageStatus.REMOVED]), `${REMOVED}. ${PKG_LINK}`],
    ['unspecified', answer([EVENTS, 99, PackageStatus.UNSPECIFIED]), `${UNKNOWN}. ${PKG_LINK}`],
    ['a status this release does not know', answer([EVENTS, 99, 9 as PackageStatus]), `${UNKNOWN}. ${PKG_LINK}`],
    ['Unimplemented', new ConnectError('404 Not Found', Code.Unimplemented), `${NO_CHECK}. ${SDK_LINK}`],
    ['the first of two entries, which holds', answer([EVENTS, 3], [EVENTS, 5]), `${BEHIND}. ${SDK_LINK}`],
    ['the first of two entries, which runs', answer([EVENTS, 5], [EVENTS, 3]), undefined],
  ])('decides each status: %s', async (_, reply, held) => {
    const f = fake()
    if (reply instanceof Error) f.fail(reply)
    else f.serve(reply)
    const gate = new Gate(config(f))
    const read = await gate.check(EVENTS).then(
      () => 'ran',
      (err: unknown) => err,
    )
    if (held === undefined) {
      expect(read).toBe('ran')
      return
    }
    expect(read).toBeInstanceOf(IncompatibleError)
    expect(read).toBeInstanceOf(PugError)
    expect(read).toMatchObject({ name: 'IncompatibleError', code: Code.Unimplemented, message: held })
  })

  it.each<[string, CheckCompatibilityResponse | Error, string]>([
    ['behind', answer([EVENTS, 3]), `holding events: ${BEHIND}.${KEPT} ${SDK_LINK}`],
    ['missing', answer([IDENTIFY, 2]), `holding events: ${MISSING}.${KEPT} ${SDK_LINK}`],
    [
      'no-check',
      new ConnectError('404 Not Found', Code.Unimplemented),
      `holding events: ${NO_CHECK}.${KEPT} ${SDK_LINK}`,
    ],
    ['removed', answer([EVENTS, 9, PackageStatus.REMOVED]), `holding events: ${REMOVED}. ${PKG_LINK}`],
    ['disabled', answer([EVENTS, 9, PackageStatus.DISABLED]), `holding events: ${DISABLED}. ${PKG_LINK}`],
    ['unknown', answer([EVENTS, 99, PackageStatus.UNSPECIFIED]), `holding events: ${UNKNOWN}. ${PKG_LINK}`],
  ])('words each queue hold: %s', async (_, reply, line) => {
    const f = fake()
    if (reply instanceof Error) f.fail(reply)
    else f.serve(reply)
    const verdict = await new Gate(config(f)).queue(EVENTS, 'events', 10000).ready()
    expect(verdict.kind).toBe('hold')
    expect(lines(errors)).toEqual([`[Pug SDK] ${line}`])
  })

  it('words an identify hold with its own queue and cap', async () => {
    const f = fake()
    f.serve(answer([IDENTIFY, 1]))
    const verdict = await new Gate(config(f)).queue(IDENTIFY, 'identifies', 500).ready()
    expect(verdict).toMatchObject({
      kind: 'hold',
      error: {
        message: `this server serves sdk.profiles.v1 minor 1, and sdk-node 0.2.0 needs minor 2 or later. ${SDK_LINK}`,
      },
    })
    expect(lines(errors)).toEqual([
      '[Pug SDK] holding identifies: this server serves sdk.profiles.v1 minor 1, and sdk-node 0.2.0 needs minor 2' +
        ` or later. They are kept (up to 500) and sent once the server is upgraded. ${SDK_LINK}`,
    ])
  })

  it('asks nothing until a send or read needs it', () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const gate = new Gate(config(f))
    gate.queue(EVENTS, 'events', 10000)
    expect(f.calls).toHaveLength(0)
  })

  it('names the SDK in the request', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    await new Gate(config(f)).check(EVENTS)
    expect(f.calls[0]?.req).toMatchObject({ sdk: 'sdk-node', sdkVersion: '0.2.0', requiredMinors: REQUIRED })
  })

  it('shares one call', async () => {
    const f = fake()
    const call = f.hang()
    const gate = new Gate(config(f))
    const reads = Array.from({ length: 50 }, () =>
      gate.check(EVENTS).then(
        () => 'ran',
        (err: Error) => err.message,
      ),
    )
    call.resolve(answer([EVENTS, 3]))
    expect(new Set(await Promise.all(reads))).toEqual(new Set([`${BEHIND}. ${SDK_LINK}`]))
    expect(f.calls).toHaveLength(1)
  })

  it('backs off after failures', async () => {
    let random = 0.5
    const f = fake()
    f.fail(down())
    const gate = new Gate(config(f, () => random))
    const events = gate.queue(EVENTS, 'events', 10000)
    for (const wait of [5000, 10000, 20000, 40000, 80000, 160000, 300000, 300000]) {
      expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: wait })
      advance(wait - 1)
      expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: 1 })
      advance(1)
    }
    expect(f.calls).toHaveLength(8)

    // Plus or minus 20%.
    random = 0
    expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: 240000 })
    advance(240000)
    random = 1
    expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: 360000 })

    // A read asks even in a backoff, and fails with the call's own error.
    await expect(gate.check(EVENTS)).rejects.toThrow('the server is down')
    expect(f.calls).toHaveLength(11)

    // A success resets the backoff.
    random = 0.5
    f.serve(answer([EVENTS, 4]))
    await gate.check(EVENTS)
    f.fail(down())
    expect(await events.recheck()).toMatchObject({ kind: 'failed', retryMs: 5000 })
  })

  it.each<[string, (f: Fake) => void]>([
    ['ResourceExhausted', f => f.fail(new ConnectError('slow down', Code.ResourceExhausted))],
    ['Internal', f => f.fail(new ConnectError('oops', Code.Internal))],
    ['a plain TypeError', f => f.fail(new TypeError('fetch failed'))],
    ['a synchronous throw from the call', f => f.throwNow(new TypeError('bad request'))],
    ['an answer with no packages', f => f.serve(answer())],
  ])('counts %s as a failure, never as an older server', async (_, script) => {
    const f = fake()
    script(f)
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: 5000 })
    expect(errors).not.toHaveBeenCalled()
    advance(5000)
    f.serve(answer([EVENTS, 4]))
    expect(await events.ready()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(2)
  })

  it('names an answer with no packages as the failure', async () => {
    const f = fake()
    f.serve(answer())
    const read = await new Gate(config(f)).check(EVENTS).catch((err: unknown) => err)
    expect(read).toBeInstanceOf(ConnectError)
    expect(read).toMatchObject({ code: Code.Internal })
  })

  it('re-checks a hold after five minutes', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 3]))
    const events = new Gate(config(f)).queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 300000 })
    advance(299999)
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 1 })
    expect(f.calls).toHaveLength(1)

    f.serve(answer([EVENTS, 5]))
    advance(1)
    expect(await events.ready()).toEqual({ kind: 'run' })
    expect(await events.ready()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(2)
    expect(lines(infos)).toEqual(['[Pug SDK] the server now serves sdk.events.v1 minor 5; sending held events.'])

    // The re-check is jittered too.
    const early = fake()
    early.serve(answer([EVENTS, 3]))
    const jittered = new Gate(config(early, () => 0)).queue(EVENTS, 'events', 10000)
    expect(await jittered.ready()).toMatchObject({ kind: 'hold', retryMs: 240000 })
  })

  it('retries a failed re-check on the backoff, keeping the hold', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 3]))
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'hold' })
    advance(5 * MIN)
    f.fail(down())
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 5000 })
    await expect(gate.check(EVENTS)).rejects.toBeInstanceOf(IncompatibleError)
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 5000 })
    expect(f.calls).toHaveLength(2)

    advance(5000)
    f.serve(answer([EVENTS, 4]))
    expect(await events.ready()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(3)
  })

  it('re-checks a no-check answer on the hold schedule', async () => {
    const f = fake()
    f.fail(new ConnectError('404 Not Found', Code.Unimplemented))
    const events = new Gate(config(f)).queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 300000 })
    advance(300000)
    expect(await events.ready()).toMatchObject({ kind: 'hold', retryMs: 300000 })
    expect(f.calls).toHaveLength(2)
  })

  it('refreshes hourly in the background', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toEqual({ kind: 'run' })
    advance(60 * MIN - 1)
    expect(await events.ready()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(1)

    advance(MIN + 1)
    const refresh = f.hang()
    expect(await atOnce(events.ready())).toEqual({ kind: 'run' })
    await expect(atOnce(gate.check(EVENTS))).resolves.toBeUndefined()
    expect(f.calls).toHaveLength(2)
    refresh.resolve(answer([EVENTS, 4]))
  })

  it('keeps the answer when a refresh fails', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toEqual({ kind: 'run' })
    advance(61 * MIN)
    f.fail(down())
    expect(await events.ready()).toEqual({ kind: 'run' })
    await settle()
    expect(f.calls).toHaveLength(2)

    expect(await events.ready()).toEqual({ kind: 'run' })
    await expect(gate.check(EVENTS)).resolves.toBeUndefined()
    await settle()
    expect(f.calls).toHaveLength(2)

    advance(5000)
    f.serve(answer([EVENTS, 4]))
    expect(await events.ready()).toEqual({ kind: 'run' })
    await settle()
    expect(f.calls).toHaveLength(3)
  })

  it('rechecks at once and decides on the fresh answer', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const events = new Gate(config(f)).queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toEqual({ kind: 'run' })
    f.serve(answer([EVENTS, 3]))
    expect(await events.recheck()).toMatchObject({ kind: 'hold', retryMs: 300000 })
    f.serve(answer([EVENTS, 4]))
    expect(await events.recheck()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(3)
  })

  it('a failed recheck decides nothing', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    expect(await events.ready()).toEqual({ kind: 'run' })
    f.fail(down())
    expect(await events.recheck()).toMatchObject({ kind: 'failed', retryMs: 5000 })
    expect(await events.ready()).toEqual({ kind: 'run' })
    await expect(gate.check(EVENTS)).resolves.toBeUndefined()
    expect(f.calls).toHaveLength(2)

    expect(await events.recheck()).toMatchObject({ kind: 'failed', retryMs: 10000 })
    expect(f.calls).toHaveLength(3)
  })

  it('final asks once with no answer, backoff or not', async () => {
    const f = fake()
    f.fail(down())
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    const identifies = gate.queue(IDENTIFY, 'identifies', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'failed', retryMs: 5000 })

    const timeout = new ConnectError('timed out', Code.DeadlineExceeded)
    f.fail(timeout)
    const first = await events.final()
    const second = await identifies.final()
    expect(first).toMatchObject({ kind: 'failed' })
    expect(first.kind === 'failed' && first.error).toBe(timeout)
    expect(second.kind === 'failed' && second.error).toBe(timeout)
    expect(f.calls).toHaveLength(2)
  })

  it('final decides the answer its one ask gets, without logging a hold', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 3]))
    const verdict = await new Gate(config(f)).queue(EVENTS, 'events', 10000).final()
    expect(verdict).toMatchObject({ kind: 'hold', error: { message: `${BEHIND}. ${SDK_LINK}` } })
    expect(errors).not.toHaveBeenCalled()
  })

  it('final decides a known answer without asking', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 3], [IDENTIFY, 2]))
    const gate = new Gate(config(f))
    const events = gate.queue(EVENTS, 'events', 10000)
    const identifies = gate.queue(IDENTIFY, 'identifies', 10000)
    expect(await events.ready()).toMatchObject({ kind: 'hold' })
    advance(61 * MIN)
    f.serve(answer([EVENTS, 4], [IDENTIFY, 2]))
    expect(await events.final()).toMatchObject({ kind: 'hold' })
    expect(await identifies.final()).toEqual({ kind: 'run' })
    expect(f.calls).toHaveLength(1)
  })

  it('logs a hold once', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 3]))
    const events = new Gate(config(f)).queue(EVENTS, 'events', 10000)
    for (let i = 0; i < 20; i++) await events.ready()
    expect(errors).toHaveBeenCalledTimes(1)

    advance(5 * MIN)
    f.serve(answer([EVENTS, 9, PackageStatus.REMOVED]))
    await events.ready()
    expect(lines(errors)).toEqual([
      `[Pug SDK] holding events: ${BEHIND}.${KEPT} ${SDK_LINK}`,
      `[Pug SDK] holding events: ${REMOVED}. ${PKG_LINK}`,
    ])

    // The same hold logs again once a hold has ended in between.
    advance(5 * MIN)
    f.serve(answer([EVENTS, 4]))
    expect(await events.ready()).toEqual({ kind: 'run' })
    f.serve(answer([EVENTS, 3]))
    expect(await events.recheck()).toMatchObject({ kind: 'hold' })
    expect(errors).toHaveBeenCalledTimes(3)
    expect(lines(errors)[2]).toBe(lines(errors)[0])
  })

  it('warns deprecated once per process', async () => {
    const deprecated = answer(
      [EVENTS, 4, PackageStatus.DEPRECATED, '2031-06-01'],
      [ACTIVITY, 1, PackageStatus.DEPRECATED],
    )
    const f = fake()
    f.serve(deprecated)
    const gate = new Gate(config(f))
    await gate.queue(EVENTS, 'events', 10000).ready()
    await gate.queue(EVENTS, 'events', 10000).ready()
    await gate.check(EVENTS)
    await gate.check(ACTIVITY)
    await gate.check(ACTIVITY)
    const other = fake()
    other.serve(deprecated)
    await new Gate(config(other)).check(EVENTS)
    expect(lines(warns)).toEqual([
      '[Pug SDK] pug releases from 2031-06-01 may stop serving sdk.events.v1; upgrade sdk-node. https://compat.pugs.dev/#sdk.events.v1',
      '[Pug SDK] this server has deprecated shared.activity.v1; upgrade sdk-node. https://compat.pugs.dev/#shared.activity.v1',
    ])
  })

  it('close aborts the call in flight', async () => {
    const f = fake()
    f.hang()
    const gate = new Gate(config(f))
    const read = gate.check(EVENTS).catch((err: unknown) => err)
    expect(f.calls[0]?.signal.aborted).toBe(false)
    gate.close()
    expect(f.calls[0]?.signal.aborted).toBe(true)
    expect(await read).toMatchObject({ code: Code.Canceled })
  })

  it('starts no background refresh once closed', async () => {
    const f = fake()
    f.serve(answer([EVENTS, 4]))
    const gate = new Gate(config(f))
    await gate.check(EVENTS)
    gate.close()
    advance(61 * MIN)
    await gate.check(EVENTS)
    await settle()
    expect(f.calls).toHaveLength(1)
  })

  it('background failures stay handled', async () => {
    const unhandled = vi.fn()
    process.on('unhandledRejection', unhandled)
    try {
      const f = fake()
      f.serve(answer([EVENTS, 4]))
      const gate = new Gate(config(f))
      const events = gate.queue(EVENTS, 'events', 10000)
      await events.ready()

      advance(61 * MIN)
      f.fail(down())
      await events.ready()
      await settle()

      advance(5000)
      f.hang()
      await events.ready()
      gate.close()
      await settle()
      await settle()

      expect(f.calls).toHaveLength(3)
      expect(unhandled).not.toHaveBeenCalled()
    } finally {
      process.off('unhandledRejection', unhandled)
    }
  })
})
