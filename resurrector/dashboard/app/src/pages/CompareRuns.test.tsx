// Compare runs: one line and one row of statistics per bag, from what the
// API measured. The charts are stubbed; what they're given is the test.

import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { api, ApiError, type Bag, type FieldStats, type SeriesLine } from '../api'
import { ErrorToastProvider } from '../ErrorToast'
import Compare from './Compare'
import CompareRuns from './CompareRuns'

const plotted = vi.hoisted(() => ({ data: [] as any[], layout: {} as any }))
vi.mock('react-plotly.js', () => ({
  default: (props: typeof plotted) => { Object.assign(plotted, props); return <div data-testid="chart" /> },
}))

const bag = (id: number, label: string, more: Partial<Bag> = {}): Bag => ({
  id, label, path: `/data/${label}.mcap`, duration_sec: 10, size_bytes: 1000, message_count: 10, health_score: 95,
  topics: [{ name: '/signal', message_type: 'std_msgs/msg/Float64', message_count: 10 }], tags: [], ...more,
})

const field = (name: string, count: number, mean: number, missing = 0): FieldStats =>
  ({ name, count, missing, infinite: 0, min: mean - 1, mean, max: mean + 1, std: 0.5 })

const compare = vi.fn<typeof api.compareTopicSeries>()

beforeEach(() => {
  vi.spyOn(api, 'listBags').mockResolvedValue([
    bag(1, 'run_a/run'), bag(2, 'run_b/run'), bag(3, 'gone', { missing: true }),
    bag(4, 'other', { topics: [{ name: '/odom', message_type: 'x', message_count: 1 }] }),
  ])
  compare.mockReset().mockImplementation(async body => ({
    topic: body.topic, bag_ids: body.bag_ids, labels: ['run_a/run', 'run_b/run'],
    totals: [4, 2], downsampled: [false, false],
    series: [
      { data: { t: [0, 1, 2, 3], v: [1, null, 1, 1] }, 'stamp.sec': { t: [0, 1], v: [5, 6] } },
      { data: { t: [0, 1], v: [5, 6] } },
    ] as Record<string, SeriesLine>[],
    ...(body.diff && { diff: { column: body.diff, t: [0, 1], v: [4, null] } }),
  }))
  vi.spyOn(api, 'compareTopicSeries').mockImplementation(compare)
  vi.spyOn(api, 'getTopicStats').mockImplementation(async id => ({
    topic: '/signal', messages: 1000, first_sec: 0, last_sec: 10, left_out: {},
    fields: id === 1 ? [field('data', 900, 5, 100), field('stamp.sec', 1000, 7)] : [field('data', 60_000, 9)],
  }))
})

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

const open = (Page: () => JSX.Element | null, address = '/') => render(
  <MemoryRouter initialEntries={[address]}><ErrorToastProvider><Page /></ErrorToastProvider></MemoryRouter>)

async function overlay() {
  open(CompareRuns)
  fireEvent.click(await screen.findByRole('button', { name: 'run_a/run' }))
  fireEvent.click(screen.getByRole('button', { name: 'run_b/run' }))
  fireEvent.change(screen.getByLabelText('Topic'), { target: { value: '/signal' } })
}
const rows = () => screen.getAllByRole('row').slice(1).map(r => within(r).getAllByRole('cell').map(c => c.textContent))

it('names the lines as the bags are, and tells the times of a short run apart', async () => {
  // Would catch: Plotly reading a<b>.mcap as bold, and t=0.000s for every
  // message of a run of 2 ms.
  compare.mockImplementation(async body => ({
    topic: body.topic, bag_ids: body.bag_ids, labels: ['a<b>', 'c&amp;d'], totals: [3, 2], downsampled: [false, false],
    series: [{ data: { t: [0, 0.0004, 0.002], v: [1, 2, 3] } }, { data: { t: [0, 0.0004], v: [5, 6] } }],
  }))
  await overlay()
  await screen.findByTestId('chart')
  expect(plotted.data.map(d => d.name)).toEqual(['a&lt;b>', 'c&amp;amp;d'])
  expect(plotted.data.map(d => /%\{x:\.(\d)f\}/.exec(d.hovertemplate)?.[1])).toEqual(['6', '6'])
})

it('draws each bag as its own line, with a gap where a value is missing', async () => {
  // Would catch: two bags called run.mcap drawn as one line, and a missing
  // value drawn as 0.
  await overlay()
  await screen.findByTestId('chart')
  expect(plotted.data.map(d => [d.name, d.y])).toEqual([
    ['run_a/run', [1, null, 1, 1]], ['run_b/run', [5, 6]],
  ])
})

it('counts every message with a value, not the points drawn', async () => {
  // Would catch: n = 2,000 and the mean of the drawn lows and highs for a
  // run of 60,000 messages.
  await overlay()
  await waitFor(() => expect(rows()).toEqual([
    ['run_a/run', '900 of 1,000', '5', '4', '6', '0.5000'],
    ['run_b/run', '60,000', '9', '8', '10', '0.5000'],
  ]))
})

it('writes numbers the way the notebook does', async () => {
  // Would catch: a mean of 0.2362 written 2.362e-1, a hover box that rounds
  // 0.00012 to 0.0001, an axis from 0 to 200μ.
  const answer = await compare({ bag_ids: [1, 2], topic: '/signal' })
  compare.mockResolvedValue({ ...answer, series: [{ data: { t: [0, 1], v: [0.00012, 0.2362] } }, answer.series[1]] })
  await overlay()
  await screen.findByTestId('chart')
  expect(plotted.data[0].customdata).toEqual(['0.0001200', '0.2362'])
  expect(plotted.data[0].hovertemplate).toContain('%{customdata}')
  expect(plotted.layout.yaxis).toMatchObject({ exponentformat: 'e', minexponent: 6 })
})

it('asks the server for the difference, only of a column both have', async () => {
  // Would catch: a difference worked out from the drawn points, or a failed
  // overlay because one of the two has no such column.
  await overlay()
  fireEvent.click(await screen.findByLabelText('Show diff (B − A)'))
  await waitFor(() => expect(plotted.data[2]).toMatchObject({ name: 'run_b/run − run_a/run', x: [0, 1], y: [4, null] }))
  expect(compare.mock.lastCall![0]).toMatchObject({ bag_ids: [1, 2], diff: 'data' })

  fireEvent.change(screen.getByLabelText('Column:'), { target: { value: 'stamp.sec' } })
  await waitFor(() => expect(compare.mock.lastCall![0].diff).toBeUndefined())
  expect(screen.getByLabelText('Show diff (B − A)')).toHaveProperty('disabled', true)
  expect(rows()[1]).toEqual(['run_b/run', 'This bag has no such column'])
})

it('rounding is not a difference', async () => {
  // Would catch: the difference's axis zoomed in on 1e-15, so two equal runs
  // looked full of spikes.
  await overlay()
  const answer = await compare({ bag_ids: [1, 2], topic: '/signal' })
  compare.mockResolvedValue({ ...answer, diff: { column: 'data', t: [0, 1], v: [4e-16, -8e-16] } })
  fireEvent.click(await screen.findByLabelText('Show diff (B − A)'))
  await waitFor(() => expect(plotted.data).toHaveLength(3))
  expect(plotted.layout.yaxis2.range).toEqual([-0.06, 0.06])
})

it('offsets are asked for once, when applied', async () => {
  await overlay()
  await screen.findByTestId('chart')
  fireEvent.change(screen.getByLabelText('Offset of run_b/run in seconds'), { target: { value: '1.5' } })
  expect(compare).toHaveBeenCalledTimes(1)
  fireEvent.click(screen.getByRole('button', { name: 'Apply offsets' }))
  await waitFor(() => expect(compare.mock.lastCall![0].offsets_sec).toEqual([0, 1.5]))
})

it('says why a bag can’t be read, and tries again', async () => {
  // Would catch: "Click a bag chip + topic to load the overlay." once the
  // toast with the reason was gone.
  compare.mockRejectedValueOnce(new ApiError(404, "run.mcap isn't at /data/run.mcap any more.", ''))
  await overlay()
  expect((await screen.findByRole('alert')).textContent).toContain("run.mcap isn't at /data/run.mcap any more.")
  fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
  await screen.findByTestId('chart')
})

it('offers no bag whose file is gone, and names one without the topic', async () => {
  await overlay()
  expect(screen.getByRole('button', { name: 'gone (file missing)' })).toHaveProperty('disabled', true)
  fireEvent.click(screen.getByRole('button', { name: 'other' }))
  expect(await screen.findByText(/other has no \/signal/)).toBeTruthy()
})

it('Compare says why it has no bags to pick, and tells two of one name apart', async () => {
  // Would catch: two empty dropdowns after the toast is gone, and two
  // entries that both read run.mcap.
  vi.mocked(api.listBags).mockRejectedValueOnce(new ApiError(503, 'The index is open in Python (PID 4242).', ''))
  open(Compare)
  expect((await screen.findByRole('alert')).textContent).toContain('The index is open in Python (PID 4242).')
  fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
  const first = await screen.findByLabelText('First bag')
  await waitFor(() => expect(within(first).getAllByRole('option').map(o => o.textContent))
    .toEqual(['Select first bag...', 'run_a/run', 'run_b/run', 'gone (file missing)', 'other']))
  fireEvent.change(first, { target: { value: '1' } })
  fireEvent.change(screen.getByLabelText('Second bag'), { target: { value: '2' } })
  expect(screen.getByRole('columnheader', { name: 'Messages in run_b/run' })).toBeTruthy()
})

it('a column the new recording hasn’t is not the one shown', async () => {
  // Would catch: an empty chart and "This bag has no such column" twice, with
  // another column's name in the menu.
  await overlay()
  await screen.findByTestId('chart')
  fireEvent.change(screen.getByLabelText('Column:'), { target: { value: 'stamp.sec' } })
  expect(plotted.data.map(d => d.y)).toEqual([[5, 6], []])
  const answer = await compare({ bag_ids: [1, 2], topic: '/signal' })
  compare.mockResolvedValue({ ...answer, series: [answer.series[1], answer.series[1]] })
  fireEvent.change(screen.getByLabelText('Offset of run_b/run in seconds'), { target: { value: '1' } })
  fireEvent.click(screen.getByRole('button', { name: 'Apply offsets' }))
  await waitFor(() => expect(plotted.data.map(d => d.y)).toEqual([[5, 6], [5, 6]]))
})

it('both pages open on what their address says', async () => {
  // Would catch: a reload or a copied address that starts over, and an old
  // address, with a bag that's gone from the library, breaking the page or
  // giving its offset to the next one.
  open(CompareRuns, '/compare-runs?bags=2,99,1,x&topic=%2Fsignal&column=data&offsets=0,3,1.5')
  await screen.findByTestId('chart')
  expect(compare).toHaveBeenCalledWith(expect.objectContaining({ bag_ids: [2, 1], topic: '/signal', offsets_sec: [0, 1.5] }))
  expect(screen.getByLabelText('Topic')).toHaveProperty('value', '/signal')
  cleanup()
  open(Compare, '/compare?first=2&second=99')
  await waitFor(() => expect(screen.getByLabelText('First bag')).toHaveProperty('value', '2'))
  expect(screen.getByLabelText('Second bag')).toHaveProperty('value', '')
})

it('says when the lines are not every message', async () => {
  // Would catch: an overlay of 300,000 messages with no word that it's their
  // lowest and highest values.
  const every = compare.getMockImplementation()!
  compare.mockImplementation(async body => ({ ...(await every(body)), totals: [300_000, 100], downsampled: [true, false] }))
  await overlay()
  expect(await screen.findByText(/^300,100 messages, drawn as \d+ points \(lows and highs\)$/)).toBeTruthy()
})
