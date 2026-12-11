import { create } from '@bufbuild/protobuf'
import { Code, ConnectError } from '@connectrpc/connect'
import { IncompatibleError } from './errors.js'
import {
  type CheckCompatibilityRequest,
  CheckCompatibilityRequestSchema,
  type CheckCompatibilityResponse,
  type Package,
  PackageStatus,
} from './gen/public/protocol/v1/protocol_pb.js'
import { log } from './logger.js'

// When to ask again (each with jitter of plus or minus 20%, except the refresh).
const RECHECK_MS = 5 * 60_000 // a hold, re-checked in case the server was upgraded
const REFRESH_MS = 60 * 60_000 // a running answer, refreshed in the background
const BACKOFF_MS = 5_000 // after a failed call, doubling with each failure in a row
const BACKOFF_CAP_MS = 5 * 60_000

const COMPAT = 'https://compat.pugs.dev/#'

/** Asks the server's CheckCompatibility. close() aborts the signal. */
export type CheckFn = (req: CheckCompatibilityRequest, signal: AbortSignal) => Promise<CheckCompatibilityResponse>

export interface GateConfig {
  readonly check: CheckFn
  /** This repository's name, sent as `sdk` and named in every message. */
  readonly sdk: string
  /** This release, sent as `sdk_version`. */
  readonly version: string
  /** Each package the client calls, at the minor this release was built against. */
  readonly requiredMinors: Readonly<Record<string, number>>
  /** The jitter source, Math.random by default. */
  readonly random?: () => number
}

/**
 * What a queue does with its items: send them, or keep them and try again in retryMs. A hold is
 * the server's answer; a failure means no answer could be had.
 */
export type Verdict =
  | { readonly kind: 'run' }
  | { readonly kind: 'hold'; readonly error: IncompatibleError; readonly retryMs: number }
  | { readonly kind: 'failed'; readonly error: unknown; readonly retryMs: number }

/** One queue's view of the gate. It logs the queue's holds, and their end. */
export interface QueueGate {
  /** Before a send: asks when a send should ask, then decides. */
  ready(): Promise<Verdict>
  /** After a send answered Unimplemented: asks at once, even in a backoff, and decides on that answer. */
  recheck(): Promise<Verdict>
  /** At close: asks once only if no answer is known, then decides. Logs no hold. */
  final(): Promise<Verdict>
}

type Answer = ReadonlyMap<string, Package> | 'no-check'
type Outcome = { readonly ok: true; readonly answer: Answer } | { readonly ok: false; readonly error: unknown }
type Reason = 'behind' | 'missing' | 'no-check' | 'removed' | 'disabled' | 'unknown'
type Decision =
  | { readonly kind: 'run'; readonly entry: Package }
  | { readonly kind: 'hold'; readonly reason: Reason; readonly facts: string; readonly link: string }

const RUN: Verdict = { kind: 'run' }

// Holds that end once the server is upgraded, so the queue keeps its items. The others need a new
// SDK release or a change on the server.
const KEPT: ReadonlySet<Reason> = new Set<Reason>(['behind', 'missing', 'no-check'])

// Deprecation warnings already logged, by text, so each is logged once per process.
const warned = new Set<string>()

const incompatible = (hold: Decision & { kind: 'hold' }) => new IncompatibleError(`${hold.facts}. ${hold.link}`)

/**
 * Decides, from the server's CheckCompatibility answer, whether each call may run. It keeps the
 * latest answer in memory, shares one call among every caller that needs it, and asks again when
 * the answer is due. It runs no timers: a caller's need is what makes it ask.
 */
export class Gate {
  private readonly request: CheckCompatibilityRequest
  private readonly random: () => number
  private answer?: Answer
  private recheckAt = 0
  private refreshAt = 0
  private failures = 0
  private retryAt = 0
  private lastError: unknown
  private inflight?: Promise<Outcome>
  private controller?: AbortController
  private closeAsk?: Promise<Outcome>
  private closed = false

  constructor(private readonly config: GateConfig) {
    this.random = config.random ?? Math.random
    this.request = create(CheckCompatibilityRequestSchema, {
      sdk: config.sdk,
      sdkVersion: config.version,
      requiredMinors: { ...config.requiredMinors },
    })
  }

  /**
   * For a read: resolves once pkg may run. Rejects with an IncompatibleError when it may not, or
   * with the call's own error when no answer could be had.
   */
  async check(pkg: string): Promise<void> {
    const outcome = this.answer === undefined ? await this.ask() : await this.revisit(pkg, this.answer)
    if (!outcome.ok) throw outcome.error
    const decision = this.decide(outcome.answer, pkg)
    if (decision.kind === 'hold') throw incompatible(decision)
  }

  /** The view for a queue of `items` (events or identifies) that calls pkg and keeps up to max. */
  queue(pkg: string, items: string, max: number): QueueGate {
    let logged: string | undefined // the hold last logged, forgotten when the hold ends
    const verdict = (decision: Decision, report: boolean): Verdict => {
      if (decision.kind === 'run') {
        if (report && logged !== undefined) {
          logged = undefined
          log.info(`the server now serves ${pkg} minor ${decision.entry.minor}; sending held ${items}.`)
        }
        return RUN
      }
      if (report) {
        const kept = KEPT.has(decision.reason)
          ? ` They are kept (up to ${max}) and sent once the server is upgraded.`
          : ''
        const line = `holding ${items}: ${decision.facts}.${kept} ${decision.link}`
        if (line !== logged) {
          logged = line
          log.error(line)
        }
      }
      return {
        kind: 'hold',
        error: incompatible(decision),
        retryMs: this.until(Math.max(this.recheckAt, this.retryAt)),
      }
    }

    return {
      ready: async () => {
        let outcome: Outcome
        if (this.answer !== undefined) outcome = await this.revisit(pkg, this.answer)
        else if (Date.now() < this.retryAt) return this.failed(this.lastError)
        else outcome = await this.ask()
        if (!outcome.ok) return this.failed(outcome.error)
        return verdict(this.decide(outcome.answer, pkg), true)
      },
      recheck: async () => {
        const outcome = await this.ask()
        if (!outcome.ok) return this.failed(outcome.error)
        return verdict(this.decide(outcome.answer, pkg), true)
      },
      final: async () => {
        const known = this.answer
        let outcome: Outcome
        if (known !== undefined) outcome = { ok: true, answer: known }
        else outcome = await (this.closeAsk ??= this.ask())
        if (!outcome.ok) return this.failed(outcome.error)
        return verdict(this.decide(outcome.answer, pkg), false)
      },
    }
  }

  /** Aborts the call in flight and starts no refresh after it. A read can still ask. */
  close(): void {
    this.closed = true
    this.controller?.abort()
  }

  // For a known answer: asks again when it's due, unless a failed call's backoff runs. A hold's
  // re-check is waited for; a running answer's hourly refresh goes on in the background. Resolves
  // to the answer to decide by, which a failed call leaves as it was.
  private async revisit(pkg: string, known: Answer): Promise<Outcome> {
    const now = Date.now()
    if (now >= this.retryAt) {
      if (this.judge(known, pkg).kind === 'hold') {
        if (now >= this.recheckAt) {
          const outcome = await this.ask()
          if (outcome.ok) return outcome
        }
      } else if (now >= this.refreshAt && !this.closed) {
        void this.ask()
      }
    }
    return { ok: true, answer: known }
  }

  // One call at a time: every caller that asks while it runs shares it.
  private ask(): Promise<Outcome> {
    this.inflight ??= this.call().finally(() => {
      this.inflight = undefined
    })
    return this.inflight
  }

  // Never rejects: a failure is an outcome, so a refresh nobody awaits can't go unhandled.
  private async call(): Promise<Outcome> {
    const controller = new AbortController()
    this.controller = controller
    try {
      const res = await this.config.check(this.request, controller.signal)
      if (res.packages.length === 0) {
        throw new ConnectError('CheckCompatibility answered with no packages', Code.Internal)
      }
      // A package listed twice is judged on its first entry.
      const packages = new Map<string, Package>()
      for (const entry of res.packages) {
        if (!packages.has(entry.name)) packages.set(entry.name, entry)
      }
      return this.settle(packages)
    } catch (error) {
      // Only Unimplemented (HTTP 404) says the server is older than CheckCompatibility. Anything
      // else, a 429, a 5xx or a network error included, is a failure to retry.
      if (ConnectError.from(error).code === Code.Unimplemented) return this.settle('no-check')
      this.failures++
      this.lastError = error
      this.retryAt = Date.now() + this.jitter(Math.min(BACKOFF_MS * 2 ** (this.failures - 1), BACKOFF_CAP_MS))
      return { ok: false, error }
    } finally {
      if (this.controller === controller) this.controller = undefined
    }
  }

  private settle(answer: Answer): Outcome {
    const now = Date.now()
    this.answer = answer
    this.failures = 0
    this.retryAt = 0
    this.recheckAt = now + this.jitter(RECHECK_MS)
    this.refreshAt = now + REFRESH_MS
    return { ok: true, answer }
  }

  private decide(answer: Answer, pkg: string): Decision {
    const decision = this.judge(answer, pkg)
    if (decision.kind === 'run' && decision.entry.status === PackageStatus.DEPRECATED) {
      this.warnDeprecated(pkg, decision.entry.sunsetDate)
    }
    return decision
  }

  private judge(answer: Answer, pkg: string): Decision {
    const { sdk, version } = this.config
    const needed = this.config.requiredMinors[pkg]
    if (answer === 'no-check') {
      return this.hold(
        'no-check',
        `this server doesn't answer CheckCompatibility, so it is older than ${sdk} ${version} supports`,
        sdk,
      )
    }
    const entry = answer.get(pkg)
    if (entry === undefined) {
      return this.hold(
        'missing',
        `this server doesn't serve ${pkg} yet, and ${sdk} ${version} needs minor ${needed} or later`,
        sdk,
      )
    }
    switch (entry.status) {
      case PackageStatus.SERVED:
      case PackageStatus.DEPRECATED:
        if (entry.minor >= needed) return { kind: 'run', entry }
        return this.hold(
          'behind',
          `this server serves ${pkg} minor ${entry.minor}, and ${sdk} ${version} needs minor ${needed} or later`,
          sdk,
        )
      case PackageStatus.DISABLED:
        return this.hold('disabled', `this server has ${pkg} turned off`, pkg)
      case PackageStatus.REMOVED:
        return this.hold('removed', `this server no longer serves ${pkg}; upgrade ${sdk} past ${version}`, pkg)
      default:
        // PACKAGE_STATUS_UNSPECIFIED, or a status added after this release.
        return this.hold(
          'unknown',
          `this server marks ${pkg} with a status ${sdk} ${version} doesn't know; upgrade ${sdk}`,
          pkg,
        )
    }
  }

  private hold(reason: Reason, facts: string, anchor: string): Decision {
    return { kind: 'hold', reason, facts, link: COMPAT + anchor }
  }

  private warnDeprecated(pkg: string, sunsetDate: string): void {
    const { sdk } = this.config
    const text = sunsetDate
      ? `pug releases from ${sunsetDate} may stop serving ${pkg}; upgrade ${sdk}. ${COMPAT}${pkg}`
      : `this server has deprecated ${pkg}; upgrade ${sdk}. ${COMPAT}${pkg}`
    if (warned.has(text)) return
    warned.add(text)
    log.warn(text)
  }

  private failed(error: unknown): Verdict {
    return { kind: 'failed', error, retryMs: this.until(this.retryAt) }
  }

  private until(at: number): number {
    return Math.max(0, at - Date.now())
  }

  private jitter(ms: number): number {
    return Math.round(ms * (0.8 + 0.4 * this.random()))
  }
}
