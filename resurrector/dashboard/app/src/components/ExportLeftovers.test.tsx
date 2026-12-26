import { cleanup, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it } from 'vitest'
import ExportLeftovers, { exportedMessage } from './ExportLeftovers'

const PLAIN = { skipped_topics: [], fields_left_out: [], replaced: false, notes: [] }

describe('a finished export', () => {
  afterEach(cleanup)

  it('says that it took the place of an earlier one', () => {
    // Would catch: the 2,001-row file of a first export replaced by a second
    // one's 201 rows, with the same "Exported to" both times.
    expect(exportedMessage('/out/run', { ...PLAIN, replaced: true }))
      .toBe('Exported to /out/run, in place of the earlier export there')
    render(<ExportLeftovers result={{ ...PLAIN, replaced: true }} />)
    expect(screen.getByTestId('export-leftovers')).toHaveTextContent('Took the place of the earlier export there.')
  })

  it('names the earlier files that are still beside it', () => {
    // Exports of one recording add up, so the folder holds more than this one.
    render(<ExportLeftovers result={{ ...PLAIN, beside: ['a.csv', 'b.csv', 'c.csv', 'd.csv', 'e.csv', 'f.csv'] }} />)
    expect(screen.getByTestId('export-leftovers'))
      .toHaveTextContent('Beside it, from earlier exports: a.csv, b.csv, c.csv, d.csv, e.csv and 1 more.')
  })

  it('shows what the exporter warned about', () => {
    // Would catch: rounded numbers told only to the server's log.
    render(<ExportLeftovers result={{ ...PLAIN, notes: ['/hw has integers beyond +/-2**53 in id'] }} />)
    expect(screen.getByTestId('export-leftovers')).toHaveTextContent('/hw has integers beyond +/-2**53 in id')
  })

  it('says why each topic has no data', () => {
    // Would catch: "No messages, so no data: /log" for a topic of 200 texts
    // that a LeRobot dataset has no place for.
    const skipped_topics = [
      { topic: '/tf', reason: 'no messages', bag: 'a.mcap' }, { topic: '/map', reason: 'no messages' },
      { topic: '/log', reason: 'no numeric fields', bag: 'a.mcap' }, { topic: '/tf', reason: 'no numeric fields', bag: 'b.mcap' },
    ]
    expect(exportedMessage('/out', { ...PLAIN, skipped_topics }))
      .toBe('Exported to /out. Not in it: 2 topics with no messages; 2 topics with no numeric fields.')
    render(<ExportLeftovers result={{ ...PLAIN, skipped_topics }} />)
    expect([...screen.getByTestId('export-leftovers').querySelectorAll('p')].map(p => p.textContent)).toEqual([
      'No messages, so no data: /tf in a.mcap; /map.',
      'No numeric fields, so no data: /log in a.mcap; /tf in b.mcap.',
    ])
  })

  it('takes no room when there is nothing to say', () => {
    const { container } = render(<ExportLeftovers result={PLAIN} />)
    expect(container).toBeEmptyDOMElement()
  })
})
