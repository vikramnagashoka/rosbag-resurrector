import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it } from 'vitest'
import type { ScanJob } from '../api'
import ScanErrors from './ScanErrors'
import ScanProgress from './ScanProgress'

afterEach(cleanup)

it('a long list says how much more there is', () => {
  // Would catch: a box cut at 220 px that looks complete.
  const errors = Array.from({ length: 23 }, (_, i) => ({ file: `/data/bad_${i}.mcap`, name: `bad_${i}.mcap`, error: 'cut short', kind: 'x' }))
  render(<ScanErrors errors={errors as never} />)
  expect(screen.getAllByRole('listitem')).toHaveLength(5)
  fireEvent.click(screen.getByRole('button', { name: 'Show all 23 bags that couldn’t be read' }))
  expect(screen.getAllByRole('listitem')).toHaveLength(23)
})

it('names the bags that read in part, and says that they are in the library', () => {
  // Would catch: a damaged bag indexed without a word, or listed as one that couldn't be read.
  const what = 'its data from 14.000 s to 20.001 s is damaged (it doesn’t decompress).'
  const { rerender } = render(<ScanErrors errors={[]} damaged={[{ file: '/data/run.mcap', name: 'run.mcap', damage: what }]} />)
  expect(screen.getByText('1 bag is indexed, but part of it is damaged:')).toBeTruthy()
  expect(screen.getByRole('list', { name: 'Bags with a damaged part' }).textContent).toBe(`run.mcap: ${what}`)
  expect(screen.queryByRole('list', { name: 'Bags that couldn’t be read' })).toBeNull()
  rerender(<ScanErrors errors={[]} damaged={['d1', 'd2'].map(d => ({ file: `/data/${d}/run.mcap`, name: `${d}/run.mcap`, damage: what }))} />)
  expect(screen.getByText('2 bags are indexed, but part of each is damaged:')).toBeTruthy()
  // Would catch: two bags of one file name listed as the same one.
  expect(screen.getAllByRole('listitem').map(li => li.textContent)).toEqual([`d1/run.mcap: ${what}`, `d2/run.mcap: ${what}`])
})

it('shows what the scan is doing in its own words', () => {
  // Would catch: "Reading looking for bags".
  const job = (message: string) => ({ progress: 0, message }) as ScanJob
  const { container, rerender } = render(<ScanProgress job={job('Looking for bags…')} stopping={false} onStop={() => {}} />)
  expect(container.querySelector('span')!.textContent).toBe('Looking for bags…')
  rerender(<ScanProgress job={job('Reading 2 of 5: a.mcap')} stopping onStop={() => {}} />)
  expect(container.querySelector('span')!.textContent).toBe('Stopping after this bag. Reading 2 of 5: a.mcap')
})
