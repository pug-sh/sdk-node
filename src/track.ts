import {
  create,
  type DescMessage,
  isMessage,
  type MessageInitShape,
  type MessageShape,
  ScalarType,
} from '@bufbuild/protobuf'
import { FieldError, isFieldError, type ReflectMessage, reflect, type ScalarValue } from '@bufbuild/protobuf/reflect'
import {
  type Duration,
  DurationSchema,
  FeatureSet_FieldPresence,
  timestampFromMs,
  timestampNow,
} from '@bufbuild/protobuf/wkt'
import { createValidator } from '@bufbuild/protovalidate'
import { uuidv7 } from 'uuidv7'
import { type PropertyValue, PropertyValueSchema } from './gen/common/v1/property_value_pb.js'
import { type Event, EventSchema, IncomingEventSchema } from './gen/sdk/events/v1/events_pb.js'
import { log } from './logger.js'
import { SDK_NAME } from './protocol.js'
import { isPlainObject } from './utils.js'
import { SDK_VERSION } from './version.js'
import {
  type EventLocation,
  type JsonValue,
  type TrackOptions,
  type WellKnownEventName,
  wellKnownSchemas,
} from './well-known-events.js'

export type {
  EventLocation,
  JsonValue,
  TrackFn,
  TrackOptions,
  WellKnownEventName,
  WellKnownEventPropsMap,
} from './well-known-events.js'

const validator = createValidator()

const isWellKnownEvent = (kind: string): kind is WellKnownEventName => Object.hasOwn(wellKnownSchemas, kind)

/** Renders a protovalidate failure result as a single human-readable string for logging. */
export const formatValidationError = (result: ReturnType<typeof validator.validate>): string =>
  result.kind === 'invalid'
    ? result.violations.map(v => v.toString()).join(', ')
    : result.kind === 'error'
      ? String(result.error)
      : ''

// proto's `string.max_len` limits to 1024 *code points*; we cap at 1024 *bytes* instead.
// A UTF-8 byte count is always >= the code-point count, so a 1024-byte cap yields <= 1024
// code points, strictly more conservative than the proto limit, never looser.
const MAX_STRING_BYTES = 1024
const utf8ByteLength = (s: string): number => new TextEncoder().encode(s).byteLength

const truncateToBytes = (s: string, max: number): string => {
  const bytes = new TextEncoder().encode(s)
  if (bytes.byteLength <= max) {
    return s
  }
  let cut = max
  while (cut > 0 && (bytes[cut] & 0xc0) === 0x80) {
    cut--
  }
  return new TextDecoder().decode(bytes.subarray(0, cut))
}

const makeStringValue = (raw: string): PropertyValue => {
  let value = raw
  if (raw.length * 3 > MAX_STRING_BYTES && utf8ByteLength(raw) > MAX_STRING_BYTES) {
    log.warn(`Property string exceeds ${MAX_STRING_BYTES} bytes, truncating`)
    value = truncateToBytes(raw, MAX_STRING_BYTES)
  }
  return create(PropertyValueSchema, { value: { case: 'stringValue', value } })
}

/**
 * Maps an untyped JS value to a PropertyValue oneof. Returns null when the value cannot
 * be represented; the caller omits the property.
 *   string → stringValue (truncated) · boolean → boolValue · number → int/double
 *   bigint → intValue · Date → timestampValue · Duration or { seconds, nanos } → durationValue
 *   other object/array → JSON string · null/undefined → drop
 */
const jsValueToPropertyValue = (v: unknown): PropertyValue | null => {
  if (v === null || v === undefined) {
    return null
  }
  if (typeof v === 'string') {
    return makeStringValue(v)
  }
  if (typeof v === 'boolean') {
    return create(PropertyValueSchema, { value: { case: 'boolValue', value: v } })
  }
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) {
      return null
    }
    if (Number.isSafeInteger(v)) {
      return create(PropertyValueSchema, { value: { case: 'intValue', value: BigInt(v) } })
    }
    return create(PropertyValueSchema, { value: { case: 'doubleValue', value: v } })
  }
  if (typeof v === 'bigint') {
    return create(PropertyValueSchema, { value: { case: 'intValue', value: v } })
  }
  if (v instanceof Date) {
    const ms = v.getTime()
    if (!Number.isFinite(ms)) {
      return null
    }
    return create(PropertyValueSchema, { value: { case: 'timestampValue', value: timestampFromMs(ms) } })
  }
  if (typeof v === 'object') {
    let json: string
    try {
      if (isDurationInit(v)) {
        return makeDurationValue(v)
      }
      json = JSON.stringify(v)
    } catch (err) {
      // Circular reference, nested bigint, throwing toJSON, etc. The caller logs a generic
      // "not representable" warning; surface the specific cause here so it isn't lost.
      log.warn('Property value is not JSON-serializable, dropping:', err)
      return null
    }
    if (json === undefined) {
      return null
    }
    return makeStringValue(json)
  }
  return null
}

/**
 * Builds a PropertyValue for a known scalar field, picking the oneof case from the field's
 * proto scalar type rather than the JS value (preserves int-vs-double). Returns null for
 * BYTES, which has no PropertyValue case.
 */
const scalarToPropertyValue = (v: ScalarValue, scalar: ScalarType): PropertyValue | null => {
  switch (scalar) {
    case ScalarType.STRING:
      return typeof v === 'string' ? makeStringValue(v) : null
    case ScalarType.BOOL:
      return typeof v === 'boolean' ? create(PropertyValueSchema, { value: { case: 'boolValue', value: v } }) : null
    case ScalarType.DOUBLE:
    case ScalarType.FLOAT:
      return typeof v === 'number' ? create(PropertyValueSchema, { value: { case: 'doubleValue', value: v } }) : null
    case ScalarType.INT32:
    case ScalarType.UINT32:
    case ScalarType.SINT32:
    case ScalarType.SFIXED32:
    case ScalarType.FIXED32:
      return typeof v === 'number' && Number.isSafeInteger(v)
        ? create(PropertyValueSchema, { value: { case: 'intValue', value: BigInt(v) } })
        : null
    case ScalarType.INT64:
    case ScalarType.UINT64:
    case ScalarType.SINT64:
    case ScalarType.SFIXED64:
    case ScalarType.FIXED64:
      return typeof v === 'bigint' ? create(PropertyValueSchema, { value: { case: 'intValue', value: v } }) : null
    default:
      return null
  }
}

// create() builds a message out of any object, dropping keys it doesn't know and skipping null and
// undefined, so a Date, `{ ms: 90000 }` or `{ seconds: null }` would go out as a zero Duration.
const checkMessageInits = (schema: DescMessage, data: Record<string, unknown>): void => {
  for (const field of schema.fields) {
    const value = data[field.localName]
    if (field.fieldKind !== 'message' || value == null || isMessage(value, field.message)) {
      continue
    }
    const keys = field.message.fields.map(f => f.localName)
    if (!isPlainObject(value) || Object.keys(value).some(k => !keys.includes(k))) {
      throw new FieldError(field, `expected a ${field.message.name} ({ ${keys.join(', ')} })`)
    }
    if (Object.values(value).some(v => v == null)) {
      throw new FieldError(field, NULLISH_DURATION)
    }
  }
}

const LONG_SCALARS = new Set([
  ScalarType.INT64,
  ScalarType.UINT64,
  ScalarType.SINT64,
  ScalarType.FIXED64,
  ScalarType.SFIXED64,
])

// Neither create() nor protovalidate type-checks values. A checked reflect set does, and turns an
// int64 number into a bigint, so a number past 2^53 is refused first: it may already be rounded.
// Strings skip the set: its UTF-8 check would reject a lone surrogate the wire sends as U+FFFD, and
// its int64 parse accepts " " and "0x10". isSet() counts an implicit-presence zero, like a
// Duration's `seconds: 0`, as unset, which would leave it a number.
const checkTypes = (r: ReflectMessage): void => {
  for (const field of r.fields) {
    if (!r.isSet(field) && field.presence !== FeatureSet_FieldPresence.IMPLICIT) {
      continue
    }
    if (field.fieldKind === 'message') {
      try {
        checkTypes(r.get(field))
      } catch (err) {
        throw isFieldError(err) ? new FieldError(field, `${err.field().localName}: ${err.message}`) : err
      }
    } else if (field.fieldKind === 'scalar') {
      const value = r.get(field)
      if (typeof value === 'number' && LONG_SCALARS.has(field.scalar) && !Number.isSafeInteger(value)) {
        throw new FieldError(field, `expected a safe integer, got ${value}`)
      }
      if (typeof value !== 'string') {
        r.set(field, value)
      } else if (field.scalar !== ScalarType.STRING) {
        throw new FieldError(field, `expected ${ScalarType[field.scalar].toLowerCase()}, got string`)
      }
    }
  }
}

const describeFieldError = (err: unknown): unknown =>
  isFieldError(err) ? `${err.field().localName}: ${err.message}` : err

const NANOS_PER_SECOND = 1_000_000_000n
// duration.proto's valid range, about ±10,000 years; the wire and the server would accept more.
const MAX_DURATION_NANOS = 315_576_000_000n * NANOS_PER_SECOND + 999_999_999n
const DURATION_OUT_OF_RANGE = 'expected a Duration within ±10,000 years'
const NULLISH_DURATION = 'seconds and nanos must not be null or undefined'

const normalizeDuration = ({ seconds, nanos }: Duration): Duration | null => {
  const total = seconds * NANOS_PER_SECOND + BigInt(nanos)
  if (total > MAX_DURATION_NANOS || total < -MAX_DURATION_NANOS) {
    return null
  }
  return create(DurationSchema, { seconds: total / NANOS_PER_SECOND, nanos: Number(total % NANOS_PER_SECOND) })
}

// protovalidate's duration.gte compares seconds before nanos, so it passes { seconds: 1, nanos: -1_500_000_000 }.
// The copy also matters: create() keeps a caller's Duration message as given, and the queued event must not share it.
const normalizeDurations = (r: ReflectMessage): void => {
  for (const field of r.fields) {
    if (field.fieldKind !== 'message' || !r.isSet(field)) {
      continue
    }
    const value = r.get(field).message
    if (!isMessage(value, DurationSchema)) {
      continue
    }
    const normalized = normalizeDuration(value)
    if (!normalized) {
      throw new FieldError(field, DURATION_OUT_OF_RANGE)
    }
    r.set(field, reflect(DurationSchema, normalized))
  }
}

// No schema says a custom property is a Duration, so the shape does: a Duration message, or an object of
// nothing but the seconds and nanos a well-known Duration field takes.
const isDurationInit = (v: object): boolean =>
  isMessage(v, DurationSchema) ||
  (isPlainObject(v) && Object.keys(v).length > 0 && Object.keys(v).every(k => k === 'seconds' || k === 'nanos'))

const makeDurationValue = (init: object): PropertyValue | null => {
  if (Object.values(init).some(v => v == null)) {
    log.warn('Property value is not a valid Duration, dropping:', NULLISH_DURATION)
    return null
  }
  const { seconds, nanos } = init as { seconds?: unknown; nanos?: unknown }
  const duration = create(DurationSchema, { seconds, nanos } as MessageInitShape<typeof DurationSchema>)
  try {
    checkTypes(reflect(DurationSchema, duration))
  } catch (err) {
    log.warn('Property value is not a valid Duration, dropping:', describeFieldError(err))
    return null
  }
  const value = normalizeDuration(duration)
  if (!value) {
    log.warn('Property value is not a valid Duration, dropping:', DURATION_OUT_OF_RANGE)
    return null
  }
  return create(PropertyValueSchema, { value: { case: 'durationValue', value } })
}

type WellKnownValidation<Desc extends DescMessage> =
  | { ok: true; msg: MessageShape<Desc>; extras: Record<string, JsonValue> }
  | { ok: false }

/** Validates a well-known event's properties against its proto schema (split into known fields + extras). */
const validateWellKnownProps = <Desc extends DescMessage>(
  schema: Desc,
  kind: string,
  data: Record<string, unknown>,
): WellKnownValidation<Desc> => {
  const knownNames = new Set(schema.fields.map(f => f.localName))
  const knownData: Record<string, unknown> = {}
  const extras: Record<string, JsonValue> = {}
  for (const [k, v] of Object.entries(data)) {
    if (knownNames.has(k)) {
      knownData[k] = v
    } else if (v === undefined || typeof v === 'function' || typeof v === 'symbol') {
      log.warn(`Extra property "${k}" on event "${kind}" has non-serializable type ${typeof v}, skipping`)
    } else {
      extras[k] = v as JsonValue
    }
  }

  let msg: MessageShape<Desc>
  try {
    checkMessageInits(schema, knownData)
    msg = create(schema, knownData as MessageInitShape<Desc>)
    const r = reflect(schema, msg)
    checkTypes(r)
    normalizeDurations(r)
  } catch (err) {
    log.error(`Event "${kind}" dropped: invalid properties for "${schema.typeName}":`, describeFieldError(err))
    return { ok: false }
  }

  const result = validator.validate(schema, msg)
  if (result.kind !== 'valid') {
    log.error(
      `Event "${kind}" dropped: properties validation failed for "${schema.typeName}":`,
      formatValidationError(result),
    )
    return { ok: false }
  }

  return { ok: true, msg, extras }
}

/** Walks a typed well-known message and builds customProperties from its set scalar and Duration fields. */
const buildKnownPropertyMap = <Desc extends DescMessage>(
  schema: Desc,
  msg: MessageShape<Desc>,
): Record<string, PropertyValue> => {
  const out: Record<string, PropertyValue> = {}
  const r = reflect(schema, msg, false)
  for (const field of schema.fields) {
    if (!r.isSet(field)) {
      continue
    }
    if (field.fieldKind === 'message') {
      const value = r.get(field).message
      if (isMessage(value, DurationSchema)) {
        out[field.localName] = create(PropertyValueSchema, { value: { case: 'durationValue', value } })
        continue
      }
    }
    if (field.fieldKind !== 'scalar') {
      log.warn(`Field "${schema.typeName}.${field.localName}" has unsupported fieldKind "${field.fieldKind}", skipping`)
      continue
    }
    const pv = scalarToPropertyValue(r.get(field), field.scalar)
    if (pv) {
      out[field.localName] = pv
    } else {
      log.warn(
        `Field "${schema.typeName}.${field.localName}" has unsupported scalar type ${ScalarType[field.scalar]}, skipping`,
      )
    }
  }
  return out
}

/**
 * Takes the names starting with `$` out of an app's props. They are auto-properties, and an event with one among its
 * custom properties fails validation. An app may set `$passive`, for an event that comes while the person isn't there;
 * any other is dropped.
 */
const splitReservedProps = (
  props: Record<string, unknown>,
  kind: string,
): { own: Record<string, unknown>; auto: Record<string, PropertyValue> } => {
  const own: Record<string, unknown> = {}
  const auto: Record<string, PropertyValue> = {}
  for (const [k, v] of Object.entries(props)) {
    if (!k.startsWith('$')) {
      own[k] = v
    } else if (k === '$passive' && typeof v === 'boolean') {
      auto[k] = create(PropertyValueSchema, { value: { case: 'boolValue', value: v } })
    } else if (v !== null && v !== undefined) {
      const reason =
        k === '$passive' ? `expected true or false, got ${typeof v}` : "keys starting with '$' are reserved"
      log.warn(`Property "${k}" on event "${kind}" was dropped: ${reason}`)
    }
  }
  return { own, auto }
}

const mapPropsViaHeuristic = (
  source: Record<string, unknown>,
  customProperties: Record<string, PropertyValue>,
  kind: string,
): void => {
  for (const [k, v] of Object.entries(source)) {
    const pv = jsValueToPropertyValue(v)
    if (pv) {
      customProperties[k] = pv
    } else if (v !== null && v !== undefined) {
      log.warn(`Property "${k}" on event "${kind}" not representable (${typeof v}), skipping`)
    }
  }
}

// Proto Timestamp tops out at year 9999; a value past it (or negative/fractional) is almost
// certainly a unit mistake: seconds or microseconds passed where epoch milliseconds are expected.
const MAX_OCCUR_TIME_MS = 253_402_300_799_000

/** `0` (the Unix epoch) is a real timestamp; anything out of range falls back rather than throwing. */
const resolveOccurTime = (timestamp?: number) => {
  if (timestamp === undefined) {
    return timestampNow()
  }
  if (Number.isInteger(timestamp) && timestamp >= 0 && timestamp <= MAX_OCCUR_TIME_MS) {
    return timestampFromMs(timestamp)
  }
  log.warn(`Ignoring invalid track timestamp ${timestamp}; expected epoch milliseconds. Using current time.`)
  return timestampNow()
}

type LocationFieldType<T> = NonNullable<T> extends number ? 'number' : NonNullable<T> extends string ? 'string' : never

const LOCATION_FIELDS: { readonly [K in keyof EventLocation]-?: LocationFieldType<EventLocation[K]> } = {
  continent: 'string',
  country: 'string',
  region: 'string',
  city: 'string',
  postalCode: 'string',
  metroCode: 'string',
  timezone: 'string',
  latitude: 'number',
  longitude: 'number',
}

const LOCATION_FIELD_NAMES = Object.keys(LOCATION_FIELDS).join(', ')

// Mirrors internal/geo/countries.go. The server stores $country unvalidated and only the
// choropleth filters it, so a bad code is aggregated into a permanent rollup dimension and
// then simply missing from the map. "XX" (Cloudflare's unknown) passes a two-letter check.
const COUNTRY_CODES = new Set(
  (
    'AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ ' +
    'BL BM BN BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR ' +
    'CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR ' +
    'GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ' +
    'ID IE IL IM IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ ' +
    'LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ ' +
    'MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF ' +
    'PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI ' +
    'SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR ' +
    'TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS XK YE YT ZA ZM ZW'
  ).split(' '),
)

// jsValueToPropertyValue files a whole number as an int, a different Variant slot from the
// Float64 one every other writer of $latitude/$longitude uses.
const makeDoubleValue = (value: number): PropertyValue =>
  create(PropertyValueSchema, { value: { case: 'doubleValue', value } })

/**
 * Renders TrackOptions.location as geo auto-properties. The server skips geo enrichment on
 * private-key requests, which is all this SDK makes, so these keys are the only geo the event
 * will ever carry; a dropped field is a permanent hole, not one filled in later.
 */
const locationProps = (location: EventLocation | undefined, kind: string): Record<string, PropertyValue> => {
  const props: Record<string, PropertyValue> = {}
  if (location === undefined || location === null) {
    return props
  }
  if (typeof location !== 'object' || Array.isArray(location)) {
    const got = Array.isArray(location) ? 'array' : typeof location
    log.warn(`Ignoring location on event "${kind}": expected an object, got ${got}`)
    return props
  }

  for (const key of Object.keys(location)) {
    if (!Object.hasOwn(LOCATION_FIELDS, key)) {
      log.warn(`Ignoring unknown location field "${key}" on event "${kind}"; expected one of ${LOCATION_FIELD_NAMES}`)
    }
  }

  const coords: { latitude?: number; longitude?: number } = {}
  for (const [field, expected] of Object.entries(LOCATION_FIELDS) as [keyof EventLocation, 'string' | 'number'][]) {
    const value = location[field]
    if (value === undefined || value === null) {
      continue
    }
    if (typeof value !== expected) {
      log.warn(`Ignoring location.${field} on event "${kind}": expected a ${expected}, got ${typeof value}`)
      continue
    }
    if (typeof value === 'number') {
      const limit = field === 'latitude' ? 90 : 180
      if (!Number.isFinite(value) || Math.abs(value) > limit) {
        log.warn(`Ignoring location.${field} ${value} on event "${kind}"; expected a number within ±${limit}`)
        continue
      }
      coords[field as 'latitude' | 'longitude'] = value
      continue
    }
    const trimmed = value.trim()
    if (trimmed === '') {
      continue
    }
    if (field === 'country') {
      const code = trimmed.toUpperCase()
      if (!COUNTRY_CODES.has(code)) {
        log.warn(
          `Ignoring location.country "${value}" on event "${kind}"; expected an ISO 3166-1 alpha-2 code like "DE"`,
        )
        continue
      }
      props.$country = makeStringValue(code)
      continue
    }
    props[`$${field}`] = makeStringValue(trimmed)
  }

  // A lone coordinate reads as a real position with the other axis at 0, so send both or neither.
  if (coords.latitude !== undefined && coords.longitude !== undefined) {
    props.$latitude = makeDoubleValue(coords.latitude)
    props.$longitude = makeDoubleValue(coords.longitude)
  } else if (coords.latitude !== undefined || coords.longitude !== undefined) {
    log.warn(`Ignoring location coordinates on event "${kind}": latitude and longitude must be set together`)
  }

  if (Object.keys(props).length === 0) {
    log.warn(`Ignoring location on event "${kind}": no usable fields; the event will carry no geo`)
  }
  return props
}

/**
 * Builds and validates an Event for ingestion. Returns null (and logs) on any validation
 * failure so the caller can drop the event without throwing.
 */
export const toEvent = (
  kind: string,
  sessionId: string,
  distinctId: string,
  props?: Record<string, unknown>,
  opts?: TrackOptions,
): Event | null => {
  const { own, auto } = splitReservedProps(props ?? {}, kind)
  let customProperties: Record<string, PropertyValue> = {}

  if (isWellKnownEvent(kind)) {
    const schema = wellKnownSchemas[kind]
    const validated = validateWellKnownProps(schema, kind, own)
    if (!validated.ok) {
      return null
    }
    customProperties = buildKnownPropertyMap(schema, validated.msg)
    mapPropsViaHeuristic(validated.extras, customProperties, kind)
  } else {
    mapPropsViaHeuristic(own, customProperties, kind)
  }

  let event: Event
  try {
    event = create(EventSchema, {
      eventId: uuidv7(),
      autoProperties: {
        ...locationProps(opts?.location, kind),
        ...auto,
        $lib: makeStringValue(SDK_NAME),
        $sdkVersion: makeStringValue(SDK_VERSION),
        $platform: makeStringValue('server'),
      },
      customProperties,
      kind,
      sessionId,
      distinctId,
      occurTime: resolveOccurTime(opts?.timestamp),
    })
  } catch (err) {
    log.error(`Event "${kind}" dropped: failed to create Event proto:`, err)
    return null
  }

  // IncomingEvent is never sent: it carries the rules the server checks each event against on arrival,
  // such as the reserved distinct_id prefixes, on top of Event's own.
  const result = validator.validate(IncomingEventSchema, create(IncomingEventSchema, { event }))
  if (result.kind !== 'valid') {
    const source = isWellKnownEvent(kind) ? 'well-known' : 'custom'
    log.error(`Event "${kind}" (${source}) failed Event-level validation:`, formatValidationError(result))
    return null
  }

  return event
}
