import { expect, it } from 'vitest'
import { joinPath } from './useSystemPaths'

it('joins as the server’s own paths are written', () => {
  // Would catch: C:\Users\me\.resurrector/config.toml, and //index.db.
  expect(joinPath('/home/me/.resurrector', 'index.db')).toBe('/home/me/.resurrector/index.db')
  expect(joinPath('/data/', 'index.db')).toBe('/data/index.db')
  expect(joinPath('C:\\Users\\me\\.resurrector', 'index.db')).toBe('C:\\Users\\me\\.resurrector\\index.db')
})
