import { Download, History, Play, ScanLine, Square, Terminal } from 'lucide-react'
import { useEffect, useState } from 'react'
import { errorMessage, segment, useApi, useResource } from '../api'
import { bytes, count, duration, numberStat, timestamp } from '../format'
import { href, navigate } from '../navigation'
import type { QueryResult, QuerySummary } from '../types'
import { Button, Empty, Loading, Notice, PageHeader, Panel, RecordsTable, Status } from '../ui'

const starter = 'SELECT schema_name\nFROM nessie.information_schema.schemata\nORDER BY schema_name'
const active = (value: string | undefined) => value === 'running' || value === 'queued'

export default function SqlWorkspace({ queryId }: { queryId: string | null }) {
  const api = useApi()
  const history = useResource<QuerySummary[]>('/queries?limit=25')
  const refreshHistory = history.refresh
  const [editor, setEditor] = useState<{ queryId: string | null; value: string | null }>({ queryId, value: queryId ? null : starter })
  const [outcome, setOutcome] = useState<QueryResult | null>(null)
  const [readError, setReadError] = useState<{ id: string; message: string } | null>(null)
  const [actionError, setActionError] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)
  const [revision, setRevision] = useState(0)
  const result = outcome?.id === queryId ? outcome : null
  const fetchError = readError?.id === queryId ? readError.message : null
  const sql = (editor.queryId === queryId ? editor.value : null) ?? result?.sql ?? ''
  const isActive = active(result?.status)

  useEffect(() => {
    if (!queryId) return
    const id = queryId
    const controller = new AbortController()
    let timer: number | undefined
    async function poll() {
      try {
        const response = await api<QueryResult>(`/queries/${segment(id)}`, { signal: controller.signal })
        if (controller.signal.aborted) return
        setOutcome(response)
        setReadError(null)
        if (active(response.status)) timer = window.setTimeout(poll, 850)
        else refreshHistory()
      } catch (error) {
        if (!controller.signal.aborted) setReadError({ id, message: errorMessage(error) })
      }
    }
    void poll()
    return () => { controller.abort(); window.clearTimeout(timer) }
  }, [api, queryId, refreshHistory, revision])

  async function perform(action: () => Promise<void>) {
    setBusy(true)
    setActionError(null)
    try { await action() } catch (error) { setActionError(errorMessage(error)) }
    finally { setBusy(false) }
  }

  function execute(explain: boolean) {
    if (!sql.trim() || busy) return
    void perform(async () => {
      const response = await api<QueryResult>('/queries', { method: 'POST', body: { sql: sql.trim(), explain } })
      setEditor({ queryId: response.id, value: response.sql })
      setOutcome(response)
      refreshHistory()
      navigate('/sql', { query: response.id })
    })
  }

  function cancel() {
    if (!result) return
    const id = result.id
    void perform(async () => {
      const response = await api<QueryResult>(`/queries/${segment(id)}`, { method: 'DELETE' })
      setOutcome(response)
      setRevision(value => value + 1)
    })
  }

  function exportCsv() {
    if (!result) return
    const id = result.id
    void perform(async () => {
      const file = await api<Blob>(`/queries/${segment(id)}/csv`)
      const url = URL.createObjectURL(file)
      const anchor = document.createElement('a')
      anchor.href = url
      anchor.download = `stratum-${id}.csv`
      document.body.append(anchor)
      anchor.click()
      anchor.remove()
      window.setTimeout(() => URL.revokeObjectURL(url), 1000)
    })
  }

  return <>
    <PageHeader title="SQL workspace" description="Run read-only Trino queries and inspect results and execution statistics." />
    <div className="workspace-grid">
      <div className="stack min-w-0">
        <Panel title="Query editor" className="editor-panel" action={<span className="engine-label"><Terminal size={14} /> Trino</span>}>
          <label className="sr-only" htmlFor="sql-editor">SQL statement</label>
          <textarea id="sql-editor" className="sql-editor" value={sql} onChange={event => setEditor({ queryId, value: event.target.value })}
            spellCheck={false} autoCapitalize="off" autoCorrect="off" maxLength={40000} placeholder="SELECT …"
            onKeyDown={event => {
              if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) { event.preventDefault(); execute(false) }
            }} />
          <div className="editor-footer">
            <div className="flex flex-wrap gap-2">
              <Button variant="primary" onClick={() => execute(false)} disabled={busy || !sql.trim()}><Play size={15} />Run query</Button>
              <Button onClick={() => execute(true)} disabled={busy || !sql.trim()}><ScanLine size={15} />Explain plan</Button>
              {isActive && <Button onClick={cancel} disabled={busy}><Square size={14} />Cancel query</Button>}
            </div><kbd aria-label="Control or Command plus Enter">Ctrl / ⌘ + Enter</kbd>
          </div>
        </Panel>
        {actionError && <Notice>{actionError}</Notice>}
        <Panel title="Results" action={result?.status === 'finished' ?
          <Button onClick={exportCsv} size="small" disabled={busy}><Download size={15} />Export CSV</Button>
          : result && <Status value={result.status} />}>
          {fetchError && <div className="panel-inset"><Notice retry={() => setRevision(value => value + 1)}>{fetchError}</Notice></div>}
          {!queryId && <Empty title="Run a query to see results" icon={Terminal} />}
          {queryId && !result && !fetchError && <Loading label="Loading query" />}
          {result && <>
            {result.error && <div className="panel-inset"><Notice>{result.error}</Notice></div>}
            <div className="result-toolbar" aria-live="polite">
              {result.status === 'finished' && <Status value={result.status} />}
              <span>{count(result.rows.length)} {result.rows.length === 1 ? 'row' : 'rows'} returned</span>
              <span>{duration(numberStat(result.stats, 'elapsedTimeMillis'))} elapsed</span>
              {numberStat(result.stats, 'processedBytes') !== null && <span>{bytes(numberStat(result.stats, 'processedBytes'))} processed</span>}
            </div>
            {result.truncated && <div className="panel-inset"><Notice variant="information">The configured result limit was reached.</Notice></div>}
            {result.columns.length > 0 && <RecordsTable caption="SQL query results" columns={result.columns.map(column => column.name)} rows={result.rows} />}
            {isActive && <Loading label="Query running" small />}
            {Object.keys(result.stats).length > 0 && <details className="definition"><summary>Execution statistics</summary>
              <pre>{JSON.stringify(result.stats, null, 2)}</pre></details>}
          </>}
        </Panel>
      </div>
      <Panel title="Query history" className="history-panel" action={<History size={17} className="text-dim" />}>
        {history.error && <div className="panel-inset"><Notice retry={history.refresh}>{history.error}</Notice></div>}
        {history.loading && !history.data && <Loading label="Loading query history" />}
        {history.data?.length === 0 && <Empty title="No query history" icon={History} />}
        <ul className="history-list">{history.data?.map(query => <li key={query.id}>
          <a href={href('/sql', { query: query.id })} aria-current={query.id === queryId ? 'page' : undefined}>
            <code>{query.sql.replace(/\s+/g, ' ')}</code><span><Status value={query.status} /><small>{timestamp(query.created_at)}</small></span>
          </a>
        </li>)}</ul>
      </Panel>
    </div>
  </>
}
