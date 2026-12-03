import { createContext, useCallback, useContext, useEffect, useState } from 'react'

const prefix = '/api/v1'

export class ApiError extends Error {
  constructor(public readonly status: number, message: string) {
    super(message)
    this.name = 'ApiError'
  }
}

interface RequestOptions {
  method?: string
  body?: unknown
  signal?: AbortSignal
}

export type RequestApi = <T>(path: string, options?: RequestOptions) => Promise<T>

export async function request<T>(path: string, options: RequestOptions = {}, token?: string): Promise<T> {
  const headers = new Headers({ Accept: 'application/json' })
  if (token) headers.set('Authorization', `Bearer ${token}`)
  if (options.body !== undefined) headers.set('Content-Type', 'application/json')
  const response = await fetch(`${prefix}${path}`, {
    method: options.method ?? 'GET',
    signal: options.signal,
    headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body),
  })
  if (!response.ok) {
    const problem = await response.json().catch(() => null)
    const detail = problem?.detail
    const message = typeof detail === 'string' ? detail
      : Array.isArray(detail) ? detail.map(item => item.msg).filter(Boolean).join('. ')
        : `Request failed (${response.status}).`
    throw new ApiError(response.status, message || `Request failed (${response.status}).`)
  }
  if (response.status === 204) return undefined as T
  if (response.headers.get('Content-Type')?.includes('text/csv')) return await response.blob() as T
  return await response.json() as T
}

export const ApiContext = createContext<RequestApi>(request)

export function useApi() {
  return useContext(ApiContext)
}

export function errorMessage(error: unknown): string {
  if (error instanceof TypeError) return 'Could not connect to the Stratum API.'
  return error instanceof Error ? error.message : 'The request could not be completed.'
}

interface ReadResult<T> {
  path: string
  revision: number
  data: T | null
  error: string | null
  receivedAt: number | null
}

export function useResource<T>(path: string | null) {
  const api = useApi()
  const [revision, setRevision] = useState(0)
  const [result, setResult] = useState<ReadResult<T> | null>(null)
  const refresh = useCallback(() => setRevision(value => value + 1), [])
  useEffect(() => {
    if (path === null) return
    const controller = new AbortController()
    api<T>(path, { signal: controller.signal }).then(data => {
      if (!controller.signal.aborted) setResult({ path, revision, data, error: null, receivedAt: Date.now() })
    }).catch(error => {
      if (!controller.signal.aborted) {
        setResult({ path, revision, data: null, error: errorMessage(error), receivedAt: null })
      }
    })
    return () => controller.abort()
  }, [api, path, revision])
  const current = path === result?.path ? result : null
  return {
    data: current?.data ?? null,
    error: current?.revision === revision ? current.error : null,
    loading: path !== null && current?.revision !== revision,
    receivedAt: current?.receivedAt ?? null,
    refresh,
  }
}

export function segment(value: string) { return encodeURIComponent(value) }
export function datasetPath(schema: string, table: string) { return `/datasets/${segment(schema)}/${segment(table)}` }
export function pipelinePath(dag: string) { return `/pipelines/${segment(dag)}/runs` }
