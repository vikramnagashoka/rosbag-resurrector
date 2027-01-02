import { test, expect } from './fixtures'

// Walkthrough: the Help page's "Use with your coding agent" card. The button
// copies a command naming this install, not a bare `resurrector`, and a blocked
// clipboard still leaves the user with something to press.

test('get the command that adds the bag tools to your coding agent', async ({ page, context, request, caption }) => {
  // Would catch: the card missing from Help, a tab showing another host's
  // command, a copy that writes something else than what is shown, a copy
  // button that does nothing when the clipboard is blocked, or the plugin
  // commands without the download its first start needs.
  await context.grantPermissions(['clipboard-read', 'clipboard-write'])
  const cli = (await (await request.get('/api/system/paths')).json()).cli_command as string
  expect(cli).not.toBe('resurrector')
  const card = page.locator('section#agent')
  const install = card.locator('.nb-cmd-row', { hasText: 'agent install' })

  await page.goto('/n/help')
  await card.scrollIntoViewIfNeeded()
  await caption('Help has a card for coding agents. It opens on Claude Code')
  await expect(card.getByRole('tab', { name: 'Claude Code' })).toHaveAttribute('aria-selected', 'true')
  await expect(install.locator('code')).toHaveText(`${cli} agent install --for claude`)

  await caption('Copy the install command. It names this install and index, so it runs even when resurrector is not on PATH')
  await install.getByRole('button').click()
  await expect(install.getByRole('button')).toHaveText('copied ✓')
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(`${cli} agent install --for claude`)

  const download = card.locator('.nb-cmd-row', { hasText: 'uvx --from' })
  await download.scrollIntoViewIfNeeded()
  await caption('Or use the plugin: copy the download, run it in a terminal, then type the two commands into Claude Code')
  await download.getByRole('button').click()
  expect(await page.evaluate(() => navigator.clipboard.readText()))
    .toBe('uvx --from rosbag-resurrector@latest resurrector --version')
  await expect(card.getByText('/plugin install resurrector@rosbag-resurrector')).toBeVisible()
  await caption('If the server failed to start, the card says how to start it again: Reconnect in /mcp')
  await expect(card.getByText(/choose Reconnect/)).toBeVisible()

  await caption('Pick Codex: its own command, and a note about trusted projects')
  await card.getByRole('tab', { name: 'Codex' }).click()
  await expect(install.locator('code')).toHaveText(`${cli} agent install --for codex`)
  await expect(card.getByText(/only in projects you trust/)).toBeVisible()

  await caption('The arrow keys move between hosts: Cursor, then VS Code Copilot')
  await page.keyboard.press('ArrowRight')
  await expect(install.locator('code')).toHaveText(`${cli} agent install --for cursor`)
  await page.keyboard.press('ArrowRight')
  await expect(install.locator('code')).toHaveText(`${cli} agent install --for vscode`)

  await page.reload()
  await card.scrollIntoViewIfNeeded()
  await caption('After a reload the card is still on the host you picked')
  await expect(card.getByRole('tab', { name: 'VS Code Copilot' })).toHaveAttribute('aria-selected', 'true')

  // The failure path: plain http from a LAN address has no navigator.clipboard.
  await page.evaluate(() => {
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined })
  })
  await caption('When the browser blocks the clipboard, the command is selected and the button names the keys')
  await install.getByRole('button').click()
  await expect(install.getByRole('button')).toHaveText(/^press (⌘C|Ctrl\+C)$/)
  expect(await page.evaluate(() => window.getSelection()?.toString())).toBe(`${cli} agent install --for vscode`)
  await caption('Done: paste it in your project folder, then restart the agent')
})
