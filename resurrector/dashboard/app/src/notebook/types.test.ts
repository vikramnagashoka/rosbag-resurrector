import { describe, expect, it } from 'vitest'
import { bagHealth, nothingFor, startingTopics } from './types'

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
      'Not scored: all but 2 s of it is damaged.'],
    [{ health_score: 98, message_count: 5, missing_part: 'Part of it is missing.' }, 'bad', 'INCOMPLETE',
      'Part of it is missing. This file alone: health score 98 of 100.'],
    [{ health_score: null, message_count: 5, missing_part: 'Part of it is missing.' }, 'bad', 'INCOMPLETE', 'Part of it is missing.'],
    [{ health_score: 98, message_count: 5, missing_part: null }, 'good', '98', 'Health score 98 of 100'],
    [{ health_score: -1, message_count: 5 }, 'none', 'NO FILE', 'The file isn’t where it was indexed any more'],
  ] as const)('%o', (bag, tier, label, title) => {
    // Would catch: a bag nobody has scored yet shown in red, as a score of 0.
    expect(bagHealth(bag)).toEqual({ tier, label, title })
  })
})

it('a new cell starts on a topic that has messages', () => {
  // Would catch: "no messages in this bag" in a cell just opened, beside a
  // topic with 4,000 of them.
  const topic = (name: string, messageCount: number, type = 'std_msgs/msg/Float64') => ({ name, messageCount, messageType: type })
  const nb = { undecodableTopics: ['/odd'], bagTopics: [
    topic('/a_quiet', 0), topic('/b', 5), topic('/odd', 9), topic('/c', 7),
    topic('/cam/a', 0, 'sensor_msgs/msg/Image'), topic('/cam/b', 2, 'sensor_msgs/msg/Image'),
    topic('/pc/a', 0, 'sensor_msgs/msg/PointCloud2'), topic('/pc/b', 2, 'sensor_msgs/msg/PointCloud2'),
  ] } as any
  expect(startingTopics(nb, 'plot').slice(0, 2)).toEqual(['/b', '/c'])
  expect(startingTopics(nb, 'plot')).toContain('/a_quiet')
  expect(startingTopics(nb, 'plot')).not.toContain('/odd')
  expect([startingTopics(nb, 'image'), startingTopics(nb, 'scene')]).toEqual([['/cam/b', '/cam/a'], ['/pc/b', '/pc/a']])
  // Would catch: no row per frame in a notebook, which bf.sync and the Sync tab give.
  expect(startingTopics(nb, 'sync')).toEqual(['/b', '/c', '/pc/b', '/cam/b', '/a_quiet', '/pc/a', '/cam/a'])
  const camera = { bagTopics: [topic('/imu', 5), topic('/cam', 5, 'sensor_msgs/msg/Image')] } as any
  expect(nothingFor('sync', camera)).toBeNull()
  expect(nothingFor('sync', { ...camera, undecodableTopics: ['/cam'] })).toMatch(/needs two topics/)
})
