import { describe, expect, it } from 'vitest'
import { REQUIRES } from './protocol.generated.js'
import { PKG_ACTIVITY, PKG_EVENTS, PKG_IDENTIFY, PKG_INSIGHTS, PKG_PROFILES } from './protocol.js'

describe('REQUIRES', () => {
  it('names every package the client calls', () => {
    const called = [PKG_EVENTS, PKG_IDENTIFY, PKG_PROFILES, PKG_ACTIVITY, PKG_INSIGHTS]
    expect(Object.keys(REQUIRES).sort()).toEqual([...called].sort())
    expect(new Set(called).size).toBe(5)
    for (const minor of Object.values(REQUIRES)) {
      expect(Number.isInteger(minor) && minor >= 1).toBe(true)
    }
  })
})
