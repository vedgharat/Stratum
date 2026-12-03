import { useSyncExternalStore } from 'react'

function subscribe(callback: () => void) {
  window.addEventListener('hashchange', callback)
  return () => window.removeEventListener('hashchange', callback)
}

function readHash() { return window.location.hash.slice(1) || '/overview' }

export function useLocation() {
  const location = useSyncExternalStore(subscribe, readHash)
  const [path, query] = location.split('?', 2)
  return { path, params: new URLSearchParams(query) }
}

export function href(path: string, params?: Record<string, string>) {
  const query = params ? new URLSearchParams(params).toString() : ''
  return `#${path}${query ? `?${query}` : ''}`
}

export function navigate(path: string, params?: Record<string, string>) {
  window.location.hash = href(path, params)
}

export function decodeSegment(value: string) {
  try { return decodeURIComponent(value) } catch { return value }
}
