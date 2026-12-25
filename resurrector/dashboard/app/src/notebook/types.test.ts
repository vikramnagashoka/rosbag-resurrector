import { describe, expect, it } from 'vitest'
import { bagHealth } from './types'

describe('bagHealth', () => {
  it.each([
    [{ health_score: 98, message_count: 5 }, 'good', '98', 'Health score 98 of 100'],
    [{ health_score: 0, message_count: 5 }, 'bad', '0', 'Health score 0 of 100'],
    [{ health_score: null, message_count: 5 }, 'none', 'NOT SCORED', 'Not scored yet: a Health report shows its score'],
    // The server stores 0 for a bag without messages.
    [{ health_score: 0, message_count: 0 }, 'none', 'EMPTY', 'Empty: this bag has no messages to score'],
    [{ health_score: null, message_count: 0 }, 'none', 'EMPTY', 'Empty: this bag has no messages to score'],
    [{ health_score: 98, message_count: 5, missing: true }, 'none', 'NO FILE', 'The file isn’t where it was indexed any more'],
    [{ health_score: null, message_count: 5, damage: 'all but 2 s of it is damaged.' }, 'bad', 'DAMAGED',
      'Not scored: all but 2 s of it is damaged. The rest of it reads.'],
    [{ health_score: -1, message_count: 5 }, 'none', 'NO FILE', 'The file isn’t where it was indexed any more'],
  ] as const)('%o', (bag, tier, label, title) => {
    // Would catch: a bag nobody has scored yet shown in red, as a score of 0.
    expect(bagHealth(bag)).toEqual({ tier, label, title })
  })
})
