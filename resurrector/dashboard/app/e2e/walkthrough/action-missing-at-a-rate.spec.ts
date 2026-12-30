import { knownBag } from '../knownBag'
import { test, expect } from './fixtures'

test('a rate that passes over every value of the action is refused, and another one is not', async ({ page, caption, request }) => {
  // Would catch: a dataset whose action is NaN in every step called a
  // success, and a reason that stays on the form after the setting it names
  // was changed.
  await knownBag(request)
  const name = 'walkthrough-action'
  expect((await request.post('/api/datasets', { data: { name } })).ok()).toBe(true)
  try {
    await page.goto('/n/datasets')
    await page.getByRole('button', { name: new RegExp(`^${name}`) }).click()
    await page.getByRole('button', { name: 'New version' }).click()
    const form = page.getByRole('dialog', { name: `New version of ${name}` })

    await caption('/with_nan is NaN in every 5th message, 20 times a second. Take it as the action.')
    await form.getByText('known_values.mcap', { exact: true }).click()
    const topics = form.getByRole('group', { name: 'Topics', exact: true })
    for (const box of await topics.getByRole('checkbox').all()) await box.uncheck()
    for (const topic of ['/ramp', '/with_nan']) await topics.getByRole('checkbox', { name: topic, exact: true }).check()
    await form.getByLabel('Format').selectOption('rlds')
    await form.getByLabel('Synchronize topics').selectOption('nearest')
    await form.getByRole('group', { name: 'Action topics' }).getByRole('checkbox', { name: '/with_nan' }).check()

    await caption('At 2 steps a second, every step lands on a NaN. The form says so, and which setting to change.')
    await form.getByLabel('Downsample (Hz)').fill('2')
    const add = form.getByRole('button', { name: 'Add version' })
    await add.click()
    const why = form.getByRole('alert')
    await expect(why).toContainText('1,440 of its 2,001 messages have a value, and no step takes one of those')
    await expect(why).toContainText('raise the rate (2 steps a second, set with "Downsample (Hz)")')
    await expect(form.getByRole('button', { name: 'Add it anyway' })).toBeInViewport()

    await caption('Another rate: the reason goes, with the offer to add it anyway')
    await form.getByLabel('Downsample (Hz)').fill('30')
    await expect(why).toHaveCount(0)
    await expect(form.getByRole('button', { name: 'Add it anyway' })).toHaveCount(0)

    await caption('Add it. The version is there, with the action in its steps.')
    await add.click()
    await expect(form).toHaveCount(0)
    await expect(page.getByRole('row', { name: /^1\.0/ })).toContainText('1 bag')
  } finally {
    await request.delete(`/api/datasets/${name}`)
  }
})
