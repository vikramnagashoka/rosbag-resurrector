import AxeBuilder from '@axe-core/playwright'
import type { Page } from '@playwright/test'

// What axe holds against the page as it stands, one line per element. It
// skips the contrast of text scrolled out of view, so use a tall window.
export async function axeFindings(page: Page): Promise<string[]> {
  const results = await new AxeBuilder({ page }).analyze()
  return results.violations.flatMap(v => v.nodes.map(n => `${v.id}: ${n.target.join(' ')}`))
}
