import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { api, type Bag } from '../api'
import NewVersion from './NewVersion'
import VersionContents, { versionSummary } from './VersionContents'

const bag = (id: number, name: string, topics: string[]) => ({
  id, path: `/data/${name}`, topics: topics.map(t => ({ name: t, message_type: '', message_count: 1 })),
}) as unknown as Bag

beforeEach(() => {
  vi.spyOn(api, 'listBags').mockResolvedValue([
    bag(1, 'a.mcap', ['/imu', '/joints', '/odd', '/tf']), bag(2, 'b.mcap', ['/imu', '/joints', '/odd', '/gps']),
  ])
  vi.spyOn(api, 'getBagDecoders').mockResolvedValue({
    undecodable: [{ topic: '/odd', message_type: 'my/Odd', reason: '', loadable: true, damaged: false }], loaded_paths: [] })
})
afterEach(() => { cleanup(); vi.restoreAllMocks() })

const add = () => screen.getByRole('button', { name: 'Add version' })

describe.each([true, false])('NewVersion (classic: %s)', classic => {
  // Would catch: the README's "add bags to them" possible in a terminal only.
  it('makes a version of the chosen bags and the topics they share', async () => {
    const onAdd = vi.fn().mockResolvedValueOnce({ message: 'A bag has changed' }).mockResolvedValue(null)
    const onClose = vi.fn()
    render(<NewVersion classic={classic} dataset="pick" taken={[]} onAdd={onAdd} onClose={onClose} />)
    expect(add()).toBeDisabled()
    fireEvent.click(await screen.findByText('a.mcap'))
    fireEvent.click(screen.getByText('b.mcap'))
    const topics = screen.getByRole('group', { name: 'Topics' })
    await waitFor(() => expect(within(topics).getAllByRole('checkbox')).toHaveLength(2))   // /imu, /joints
    expect(topics.textContent).toContain('Not in all of these bags, so left out: /gps, /tf')
    expect(topics.textContent).toContain('Not exportable (no decoder): /odd')
    fireEvent.change(screen.getByLabelText('Synchronize topics'), { target: { value: 'nearest' } })
    fireEvent.change(screen.getByLabelText('Tolerance (ms)'), { target: { value: '25' } })
    fireEvent.change(screen.getByLabelText('Anchor'), { target: { value: '/joints' } })
    fireEvent.change(screen.getByLabelText('Downsample (Hz)'), { target: { value: '5O' } })
    // Would catch: the reason at the foot of the form, tied to no field.
    expect(add()).toBeDisabled()
    expect(screen.getByLabelText('Downsample (Hz)')).toHaveAccessibleDescription('The rate must be a number, e.g. 50.')
    fireEvent.change(screen.getByLabelText('Tolerance (ms)'), { target: { value: '2O' } })
    expect(screen.getByLabelText('Tolerance (ms)')).toHaveAccessibleDescription(/must be a number of milliseconds/)
    expect(screen.getAllByText(/must be a number/)).toHaveLength(2)
    fireEvent.change(screen.getByLabelText('Downsample (Hz)'), { target: { value: '50' } })
    expect(add()).toBeDisabled()
    fireEvent.change(screen.getByLabelText('Tolerance (ms)'), { target: { value: '25' } })
    fireEvent.click(add())
    // What the server says stays in the form, and nothing typed is lost.
    expect((await screen.findByRole('alert')).textContent).toBe('A bag has changed')
    expect(onClose).not.toHaveBeenCalled()
    fireEvent.click(add())
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(onAdd).toHaveBeenLastCalledWith({
      version: '1.0', bag_refs: [{ path: '/data/a.mcap' }, { path: '/data/b.mcap' }], topics: ['/imu', '/joints'],
      action_topics: [], sync_config: { method: 'nearest', tolerance_ms: 25, anchor: '/joints' }, export_format: 'parquet',
      downsample_hz: 50, metadata: {},
    })
  })

  it('leaves an anchor that is not in the version to the server', async () => {
    // Would catch: a 400 for an anchor whose topic was unticked after it was picked.
    const onAdd = vi.fn().mockResolvedValue(null)
    render(<NewVersion classic={classic} dataset="pick" taken={[]} onAdd={onAdd} onClose={() => {}} />)
    fireEvent.click(await screen.findByText('a.mcap'))
    const sync = screen.getByLabelText('Synchronize topics')
    await waitFor(() => expect(sync).toBeEnabled())
    fireEvent.change(sync, { target: { value: 'interpolate' } })
    fireEvent.change(screen.getByLabelText('Anchor'), { target: { value: '/tf' } })
    fireEvent.click(screen.getByLabelText('/tf'))
    expect(screen.getByLabelText('Anchor')).toHaveValue('')
    fireEvent.click(add())
    await waitFor(() => expect(onAdd).toHaveBeenCalled())
    expect(onAdd.mock.calls[0][0].sync_config).toEqual({ method: 'interpolate', tolerance_ms: null })
  })

  it('does not offer to align one topic', async () => {
    // Would catch: a version of one topic stored with a sync that no export
    // uses, and only the terminal saying so.
    const onAdd = vi.fn().mockResolvedValue(null)
    render(<NewVersion classic={classic} dataset="pick" taken={[]} onAdd={onAdd} onClose={() => {}} />)
    fireEvent.click(await screen.findByText('a.mcap'))
    const sync = screen.getByLabelText('Synchronize topics') as HTMLSelectElement
    await waitFor(() => expect(sync).toBeEnabled())
    fireEvent.change(sync, { target: { value: 'nearest' } })
    fireEvent.change(screen.getByLabelText('Tolerance (ms)'), { target: { value: 'x' } })
    expect(add()).toBeDisabled()
    for (const name of ['/joints', '/tf']) fireEvent.click(screen.getByLabelText(name))
    expect(sync).toBeDisabled()
    expect(sync.selectedOptions[0].textContent).toBe('needs two topics or more')
    expect(screen.queryByLabelText('Tolerance (ms)')).toBeNull()
    fireEvent.click(add())
    await waitFor(() => expect(onAdd).toHaveBeenCalled())
    expect(onAdd.mock.calls[0][0]).toMatchObject({ topics: ['/imu'], sync_config: null })
    fireEvent.click(screen.getByLabelText('/tf'))   // with a second one, what was picked is back
    expect(sync.value).toBe('nearest')
  })

  it('a LeRobot version has a task and action topics, and no sync of its own', async () => {
    const onAdd = vi.fn().mockResolvedValue(null)
    render(<NewVersion classic={classic} dataset="pick" taken={['1.0']} onAdd={onAdd} onClose={() => {}} />)
    fireEvent.change(screen.getByLabelText('Version'), { target: { value: '1.0' } })
    expect(screen.getByRole('dialog').textContent).toContain('already has a version 1.0')
    fireEvent.change(screen.getByLabelText('Version'), { target: { value: '1.1' } })
    fireEvent.click(await screen.findByText('a.mcap'))
    fireEvent.change(screen.getByLabelText('Synchronize topics'), { target: { value: 'nearest' } })
    fireEvent.change(screen.getByLabelText('Format'), { target: { value: 'lerobot' } })
    expect(screen.queryByLabelText('Synchronize topics')).toBeNull()
    fireEvent.change(screen.getByLabelText(/^Task/), { target: { value: 'pick up the cube' } })
    fireEvent.click(within(screen.getByRole('group', { name: 'Action topics' })).getByLabelText('/joints'))
    fireEvent.change(screen.getByLabelText('Frame rate (fps)'), { target: { value: '29.97' } })
    expect(screen.getByLabelText('Frame rate (fps)')).toHaveAccessibleDescription('Rounded to 30 fps.')
    fireEvent.click(add())
    await waitFor(() => expect(onAdd).toHaveBeenCalled())
    expect(onAdd.mock.calls[0][0]).toMatchObject({
      action_topics: ['/joints'], sync_config: null, downsample_hz: 30, metadata: { task: 'pick up the cube' },
    })
  })

  it('an action without data is added anyway only when that is asked for', async () => {
    // Would catch: the reason without a way on, and a yes for one topic taken for the next one.
    const why = '/joints isn’t taken as the action'
    const onAdd = vi.fn().mockResolvedValue({ message: why, notAnAction: true })
    const onClose = vi.fn()
    render(<NewVersion classic={classic} dataset="pick" taken={[]} onAdd={onAdd} onClose={onClose} />)
    const anyway = () => screen.queryByRole('button', { name: 'Add it anyway' })
    fireEvent.click(await screen.findByText('a.mcap'))
    fireEvent.change(screen.getByLabelText('Format'), { target: { value: 'rlds' } })
    const action = within(await screen.findByRole('group', { name: 'Action topics' }))
    fireEvent.click(action.getByLabelText('/joints'))
    expect(anyway()).toBeNull()
    fireEvent.click(add())
    expect((await screen.findByRole('alert')).textContent).toContain(why)
    expect(onAdd.mock.calls[0][0]).not.toHaveProperty('allow_any_action')

    fireEvent.click(action.getByLabelText('/joints'))
    fireEvent.click(action.getByLabelText('/tf'))
    expect(screen.queryByRole('alert')).toBeNull()
    expect(anyway()).toBeNull()
    fireEvent.click(add())
    await waitFor(() => expect(anyway()).toBeEnabled())
    expect(onAdd.mock.calls[1][0]).toMatchObject({ action_topics: ['/tf'] })
    expect(onAdd.mock.calls[1][0]).not.toHaveProperty('allow_any_action')

    fireEvent.change(screen.getByLabelText('Version'), { target: { value: '' } })
    expect(anyway()).toBeDisabled()
    fireEvent.change(screen.getByLabelText('Version'), { target: { value: '2' } })   // the same action still
    onAdd.mockResolvedValue(null)
    fireEvent.click(anyway()!)
    await waitFor(() => expect(onClose).toHaveBeenCalled())
    expect(onAdd).toHaveBeenLastCalledWith({ ...onAdd.mock.calls[1][0], version: '2', allow_any_action: true })
  })

  it('a refused action is about every setting that decides the rows', async () => {
    // Would catch: "change the tolerance", and that sentence still there with another tolerance.
    const onAdd = vi.fn().mockResolvedValue({ message: 'no step has it', notAnAction: true })
    render(<NewVersion classic={classic} dataset="pick" taken={[]} onAdd={onAdd} onClose={() => {}} />)
    fireEvent.click(await screen.findByText('a.mcap'))
    fireEvent.change(screen.getByLabelText('Format'), { target: { value: 'rlds' } })
    fireEvent.click(within(await screen.findByRole('group', { name: 'Action topics' })).getByLabelText('/joints'))
    const change = (label: string | RegExp, value: string) => fireEvent.change(screen.getByLabelText(label), { target: { value } })
    const topics = within(screen.getByRole('group', { name: 'Topics' }))
    change('Synchronize topics', 'nearest')
    const changes: [string, () => void][] = [
      ['tolerance', () => change(/^Tolerance/, '200')],
      ['no tolerance at all', () => change(/^Tolerance/, 'x')],
      ['method', () => { change(/^Tolerance/, ''); change('Synchronize topics', 'interpolate') }],
      ['anchor', () => change(/^Anchor/, '/tf')],
      ['rate', () => change('Downsample (Hz)', '10')],
      ['topics', () => fireEvent.click(topics.getByLabelText('/tf'))],
    ]
    for (const [name, make] of changes) {
      fireEvent.click(add())
      expect(await screen.findByText('no step has it'), name).toBeInTheDocument()
      change(/^Task/, `${name}, please`)   // it isn't about this one
      expect(screen.queryByText('no step has it'), name).toBeInTheDocument()
      make()
      expect(screen.queryByText('no step has it'), name).toBeNull()
      if (name === 'no tolerance at all') change(/^Tolerance/, '300')
    }
  })
})

it('a version reads as one line', () => {
  const v = { version: '1', created_at: '', export_format: 'parquet', bags: ['/a'], missing: [], changed: [], topics: null, sync: null, downsample_hz: null }
  expect(versionSummary(v)).toBe('1 bag, all topics')
  expect(versionSummary({
    ...v, bags: ['/a', '/b'], topics: ['/x'], sync: { method: 'sample_and_hold', tolerance_ms: 25 }, downsample_hz: 50,
  })).toBe('2 bags, 1 topic, sample and hold within 25 ms, 50 Hz')
  expect(versionSummary({ ...v, topics: ['/x', '/y'], sync: { method: 'nearest', tolerance_ms: null, anchor: '/y' } }))
    .toBe('1 bag, 2 topics, nearest, anchor /y')
  expect(versionSummary({ ...v, topics: ['/x', '/y'], sync: { method: 'nearest', tolerance_ms: 'no limit', anchor: null } }))
    .toBe('1 bag, 2 topics, nearest with no limit')
})

it('a version names its bags that are gone or replaced', () => {
  // Would catch: a dataset that can't be exported any more looking like one that can.
  const bag = (path: string, label: string) => ({ id: 1, path, label }) as unknown as Bag
  const v = { version: '1', created_at: '', export_format: 'parquet', bags: ['/a/run.mcap', '/b/run.mcap', '/c.mcap'],
    missing: ['/b/run.mcap'], changed: ['/c.mcap'], topics: null, sync: null, downsample_hz: null }
  const bags = [bag('/a/run.mcap', 'a/run.mcap'), bag('/b/run.mcap', 'b/run.mcap')]
  const { container } = render(<VersionContents version={v} bags={bags} />)
  expect(container.querySelector('summary')!.textContent).toBe('3 bags, all topics · 1 bag missing, 1 bag changed')
  expect(screen.getAllByRole('listitem', { hidden: true }).map(li => li.textContent)).toEqual(
    ['a/run.mcap', 'b/run.mcap (file missing)', 'c.mcap (another recording is there now)'])
  cleanup()
  expect(render(<VersionContents version={{ ...v, missing: [], changed: [] }} bags={bags} />).container.querySelector('summary')!.textContent)
    .toBe('3 bags, all topics')
  cleanup()
  // Would catch: one file of a recording in three passing for all of it.
  const note = "Part of this recording is missing: the metadata.yaml in a lists run_1.mcap, which isn't in the folder."
  const part = render(<VersionContents version={{ ...v, missing: [], changed: [], incomplete: { '/a/run.mcap': note } }} bags={bags} />)
  expect(part.container.querySelector('summary')!.textContent).toBe('3 bags, all topics · 1 bag incomplete')
  expect(screen.getAllByRole('listitem', { hidden: true })[0].textContent).toBe(`a/run.mcap. ${note}`)
  cleanup()
  // Would catch: a version of 0.9.0 with a method that never existed, found out by its export only.
  const problem = render(<VersionContents version={{ ...v, missing: [], changed: [], problem: "its sync method is 'fast', not one of nearest" }} bags={bags} />)
  expect(problem.container.querySelector('summary')!.textContent).toBe("3 bags, all topics · can't be exported")
  expect(problem.container).toHaveTextContent("Can’t be exported: its sync method is 'fast', not one of nearest. Make a new version")
})
