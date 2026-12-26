import { describe, expect, it } from 'vitest'
import { scanLine } from './scanSummary'

const bad = (file: string) => ({ file, name: file, error: "it isn't an MCAP file", kind: 'unknown' as const })

describe('scanLine', () => {
  it('counts what was indexed', () => {
    expect(scanLine('/d', { scanned: 1, indexed: 1, errors: [] })).toBe('Indexed 1 of 1 bag.')
    expect(scanLine('/d', { scanned: 56, indexed: 1, unchanged: 55, errors: [] })).toBe('Indexed 1 of 56 bags, 55 unchanged.')
    expect(scanLine('/d', { scanned: 1200, indexed: 1200, errors: [] })).toBe('Indexed 1,200 of 1,200 bags.')
  })
  it('introduces the bags it could not read', () => {
    expect(scanLine('/d', { scanned: 3, indexed: 2, errors: [bad('/d/a.mcap')] }))
      .toBe('Indexed 2 of 3 bags. One couldn’t be read:')
    expect(scanLine('/d', { scanned: 3, indexed: 1, errors: [bad('/d/a.mcap'), bad('/d/b.mcap')] }))
      .toBe('Indexed 1 of 3 bags. 2 couldn’t be read:')
  })
  it('says how far a stopped scan got', () => {
    expect(scanLine('/d', { scanned: 3, indexed: 2, total: 56, errors: [bad('/d/a.mcap')] }, true))
      .toBe('Stopped. Indexed 2 of 56 bags. One couldn’t be read:')
    expect(scanLine('/d', { scanned: 0, indexed: 0, errors: [] }, true)).toBe('Stopped before any bag was indexed.')
  })
  it('says a folder has no bags instead of "0 of 0"', () => {
    expect(scanLine('/empty', { scanned: 0, indexed: 0, errors: [] })).toMatch(/^No bags in \/empty\./)
  })
})
