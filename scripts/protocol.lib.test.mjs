import { describe, expect, it } from 'vitest'
import { readTable, renderGenerated, renderProtocolJson, resolveProtocol } from './protocol.lib.mjs'

const served = (name, minor) => ({ name, minor, status: 'PACKAGE_STATUS_SERVED' })

const table = [
  served('sdk.events.v1', 3),
  { name: 'sdk.profiles.v1', minor: 2, status: 'PACKAGE_STATUS_DEPRECATED' },
  served('shared.insights.v1', 1),
  { name: 'shared.campaigns.v1', minor: 1, status: 'PACKAGE_STATUS_REMOVED' },
]

const generate = (entries, protocol) => {
  const resolved = resolveProtocol(entries, protocol)
  return { json: renderProtocolJson(resolved), source: renderGenerated(resolved) }
}

describe('the protocol generator', () => {
  it('fills each minor from the table', () => {
    const first = generate(table, { format: 1, requires: { 'sdk.events.v1': 0, 'sdk.profiles.v1': 9 }, optional: {} })
    expect(first.json).toBe(
      '{\n  "format": 1,\n  "requires": {\n    "sdk.events.v1": 3,\n    "sdk.profiles.v1": 2\n  },\n  "optional": {}\n}\n',
    )
    expect(first.source).toContain(
      "export const REQUIRES = {\n  'sdk.events.v1': 3,\n  'sdk.profiles.v1': 2,\n} as const\n",
    )
    expect(generate(table, JSON.parse(first.json))).toEqual(first)
  })

  it('sorts the package names', () => {
    const { json } = generate(table, { format: 1, requires: { 'shared.insights.v1': 1, 'sdk.events.v1': 1 } })
    expect(Object.keys(JSON.parse(json).requires)).toEqual(['sdk.events.v1', 'shared.insights.v1'])
  })

  it('writes only ASCII', () => {
    const { json, source } = generate(table, { format: 1, requires: { 'sdk.events.v1': 1 }, optional: {} })
    expect(json + source).toMatch(/^[\x00-\x7f]*$/)
  })

  const events = { format: 1, requires: { 'sdk.events.v1': 1 }, optional: {} }
  it.each([
    [
      'a package the table lacks',
      () => resolveProtocol(table, { ...events, requires: { 'sdk.nope.v1': 1 } }),
      /sdk\.nope\.v1 is not in/,
    ],
    [
      'a package the table marks removed',
      () => resolveProtocol(table, { ...events, requires: { 'shared.campaigns.v1': 1 } }),
      /shared\.campaigns\.v1 is removed/,
    ],
    [
      'a table minor of 0',
      () => resolveProtocol([{ ...served('sdk.events.v1', 0) }], events),
      /sdk\.events\.v1 has minor 0 in/,
    ],
    [
      'a table entry with no minor',
      () => resolveProtocol([{ name: 'sdk.events.v1', status: 'PACKAGE_STATUS_SERVED' }], events),
      /sdk\.events\.v1 has no minor in/,
    ],
    [
      'a duplicate table entry, even for a package the SDK does not call',
      () => resolveProtocol([...table, served('shared.insights.v1', 2)], events),
      /shared\.insights\.v1 is listed twice in/,
    ],
    [
      'a non-empty optional',
      () => resolveProtocol(table, { ...events, optional: { 'shared.insights.v1': 1 } }),
      /optional/,
    ],
    ['format 2', () => resolveProtocol(table, { ...events, format: 2 }), /format 2/],
    ['a requires naming no package', () => resolveProtocol(table, { ...events, requires: {} }), /requires/],
    ['an unknown key', () => resolveProtocol(table, { ...events, require: {} }), /"require"/],
    [
      'an image without table.proto',
      () => readTable({ file: [{ name: 'public/protocol/v1/protocol.proto', options: {} }] }),
      /table\.proto/,
    ],
  ])('refuses %s', (_, run, error) => {
    expect(run).toThrow(error)
  })

  it('reads the packages option of table.proto from a buf JSON image', () => {
    const image = {
      file: [
        { name: 'buf/validate/validate.proto', options: {} },
        { name: 'public/protocol/v1/table.proto', options: { '[public.protocol.v1.packages]': table } },
      ],
    }
    expect(readTable(image)).toEqual(table)
  })
})
