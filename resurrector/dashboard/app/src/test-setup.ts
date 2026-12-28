// Vitest setup — extends expect with @testing-library/jest-dom matchers
// (toBeInTheDocument, toHaveAttribute, toHaveTextContent, etc.).
import '@testing-library/jest-dom'

// jsdom doesn't ship ResizeObserver. react-window v2 uses it for
// auto-sizing. Provide a no-op polyfill so virtualization tests
// don't crash; the layout doesn't need to actually measure under jsdom.
if (typeof globalThis.ResizeObserver === 'undefined') {
  globalThis.ResizeObserver = class {
    observe() {}
    unobserve() {}
    disconnect() {}
  } as unknown as typeof ResizeObserver
}

// A Map-backed localStorage: Node 22+ has its own global one that shadows
// jsdom's and is undefined without --localstorage-file.
export function memoryStorage(): Storage {
  const m = new Map<string, string>()
  return {
    get length() { return m.size },
    clear: () => m.clear(),
    getItem: k => m.get(k) ?? null,
    key: i => [...m.keys()][i] ?? null,
    removeItem: k => { m.delete(k) },
    setItem: (k, v) => { m.set(k, String(v)) },
  }
}
