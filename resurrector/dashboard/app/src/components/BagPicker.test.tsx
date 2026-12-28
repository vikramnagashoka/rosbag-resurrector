import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Bag } from '../api'
import BagPicker from './BagPicker'

afterEach(cleanup)

const bags = (n: number, more: Partial<Bag> = {}) => Array.from({ length: n }, (_, i) => ({
  id: i + 1, path: `/data/${i % 2 ? 'tuesday' : 'monday'}/run_${i + 1}.mcap`, topics: [], ...more,
})) as unknown as Bag[]
const chips = () => within(screen.getByRole('group')).getAllByRole('button').map(b => b.textContent)

describe('BagPicker', () => {
  it('shows a short library whole, without a filter', () => {
    render(<BagPicker bags={bags(12)} chosen={[3]} onToggle={() => {}} label="Bags" />)
    expect(chips()).toHaveLength(12)
    expect(screen.queryByRole('searchbox')).toBeNull()
    expect(screen.getByRole('button', { pressed: true }).textContent).toBe('run_3.mcap')
  })

  it('shows the chosen bags and the first matches of a long one', () => {
    // Would catch: a wall of 400 chips with no way to find one.
    const onToggle = vi.fn()
    render(<BagPicker bags={bags(400)} chosen={[390]} onToggle={onToggle} label="Bags" />)
    expect(chips()).toHaveLength(9)
    expect(chips()[0]).toBe('run_390.mcap')
    expect(screen.getByRole('status').textContent).toBe('and 391 more')
    const filter = screen.getByRole('searchbox')
    fireEvent.change(filter, { target: { value: 'TUESDAY run_35' } })
    // The chosen one stays; the rest is run_350, 352, 354, 356, 358.
    expect(chips()).toEqual(['run_390.mcap', 'run_350.mcap', 'run_352.mcap', 'run_354.mcap', 'run_356.mcap', 'run_358.mcap'])
    fireEvent.click(screen.getByText('run_352.mcap'))
    expect(onToggle.mock.calls[0][0].id).toBe(352)
    fireEvent.change(filter, { target: { value: 'nope' } })
    expect(chips()).toEqual(['run_390.mcap'])
    expect(screen.getByRole('status').textContent).toBe('No other bag matches “nope”')
  })

  it('a bag whose file is gone can be taken out but not put in', () => {
    const missing = bags(2, { missing: true })
    const onToggle = vi.fn()
    render(<BagPicker bags={missing} chosen={[1]} onToggle={onToggle} label="Bags" />)
    fireEvent.click(screen.getByText('run_2.mcap (file missing)'))
    expect(onToggle).not.toHaveBeenCalled()
    fireEvent.click(screen.getByText('run_1.mcap (file missing)'))
    expect(onToggle).toHaveBeenCalledOnce()
  })
})
