import type { Role } from './types'

const integer = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 })
const usd = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD', maximumFractionDigits: 0 })
const dateTime = new Intl.DateTimeFormat('en-US', { dateStyle: 'medium', timeStyle: 'short', timeZone: 'UTC' })

export const roleLabels: Record<Role, string> = {
  admin: 'Administrator',
  data_engineer: 'Data engineer',
  data_analyst: 'Data analyst',
  viewer: 'Viewer',
}

export function isEngineer(role: Role) { return role === 'admin' || role === 'data_engineer' }
export function count(value: number | null) { return value === null ? '—' : integer.format(value) }
export function currency(value: number) { return usd.format(value) }
export function percent(value: number | null) { return value === null ? '—' : `${Number(value.toFixed(1))}%` }

export function bytes(value: number | null) {
  if (value === null) return '—'
  if (value < 1024) return `${integer.format(value)} B`
  const units = ['KiB', 'MiB', 'GiB', 'TiB', 'PiB']
  const exponent = Math.min(Math.floor(Math.log(value) / Math.log(1024)), units.length)
  return `${Number((value / 1024 ** exponent).toFixed(1))} ${units[exponent - 1]}`
}

export function timestamp(value: string | null) {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.valueOf()) ? value : `${dateTime.format(date)} UTC`
}

export function shortDay(value: string) {
  const date = new Date(value)
  return Number.isNaN(date.valueOf()) ? value : date.toLocaleDateString('en-US', {
    month: 'short', day: 'numeric', timeZone: 'UTC',
  })
}

export function duration(ms: number | null) {
  if (ms === null) return '—'
  if (ms < 1000) return `${integer.format(ms)} ms`
  if (ms < 60_000) return `${Number((ms / 1000).toFixed(2))} s`
  return `${Math.floor(ms / 60_000)}m ${Math.floor(ms % 60_000 / 1000)}s`
}

export function numberStat(stats: Record<string, unknown>, name: string) {
  const value = stats[name]
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

export function displayCell(value: unknown): string {
  if (value === null || value === undefined) return 'NULL'
  return typeof value === 'object' ? JSON.stringify(value) : String(value)
}
