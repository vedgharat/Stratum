import { ArrowDownUp, ArrowLeft, ArrowRight, Database, FileText, HardDrive, Layers3, ListTree, Search } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { datasetPath, errorMessage, useApi, useResource } from '../api'
import { bytes, count, isEngineer, timestamp } from '../format'
import { href, navigate } from '../navigation'
import type { Dataset, DatasetDetail, DatasetPage, PreviewData, Role } from '../types'
import { Button, Empty, Layer, Loading, Metric, Notice, PageHeader, Panel, RecordsTable, Refresh } from '../ui'

const PAGE_SIZE = 25

export function Datasets({ params }: { params: URLSearchParams }) {
  const search = params.get('search') ?? ''
  const offset = Math.max(0, Number.parseInt(params.get('offset') ?? '', 10) || 0)
  const query = new URLSearchParams({ search, limit: String(PAGE_SIZE), offset: String(offset) })
  const datasets = useResource<DatasetPage>(`/datasets?${query}`)
  const data = datasets.data
  const page = (value: number) => href('/datasets', { search, offset: String(value) })

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const value = new FormData(event.currentTarget).get('search')?.toString().trim() ?? ''
    navigate('/datasets', value ? { search: value } : undefined)
  }

  return <>
    <PageHeader title="Data explorer" description="Find datasets in the catalog and inspect their contents and history."
      action={<Refresh loading={datasets.loading} onClick={datasets.refresh} />} />
    <Panel>
      <div className="section-toolbar">
        <form key={search} className="search-form" onSubmit={submit}>
          <label className="search-input"><Search size={17} /><span className="sr-only">Search datasets</span>
            <input name="search" placeholder="Search by dataset or schema" defaultValue={search} maxLength={128} />
          </label><Button type="submit">Search</Button>
          {search && <Button variant="ghost" asChild><a href={href('/datasets')}>Clear</a></Button>}
        </form>
        {data && <span className="subtle">{count(data.total)} {data.total === 1 ? 'dataset' : 'datasets'}</span>}
      </div>
      {datasets.error && <div className="panel-inset"><Notice retry={datasets.refresh}>{datasets.error}</Notice></div>}
      {datasets.loading && !data && <Loading label="Loading datasets" />}
      {data && !data.items.length && <Empty title={search ? 'No matching datasets' : 'The catalog is empty'}
        detail={search ? 'Try a dataset name or schema.' : 'Datasets appear here after a pipeline publishes them.'} icon={Database} />}
      {!!data?.items.length && <div className="table-scroll"><table className="dataset-list">
        <caption className="sr-only">Catalog datasets</caption><thead><tr>
          <th scope="col">Dataset</th><th scope="col">Schema</th><th scope="col">Type</th><th scope="col">Owner</th><th scope="col">Classification</th>
        </tr></thead><tbody>{data.items.map(item => <tr key={item.fqn}>
          <td><a className="table-primary dataset-link" href={href(datasetPath(item.schema_name, item.table_name))}>
            <div className="table-icon"><Database size={17} /></div><div><strong>{item.table_name}</strong><small>{item.fqn}</small></div>
          </a></td><td><Layer layer={item.schema_name} /></td><td>{item.table_type.toLowerCase().replace('base ', '')}</td>
          <td>{item.owner ?? '—'}</td><td>{item.classification ? <span className="tag">{item.classification.toLowerCase()}</span> : '—'}</td>
        </tr>)}</tbody>
      </table></div>}
      {data && (offset > 0 || data.total > PAGE_SIZE) && <div className="table-pagination">
        <span>{data.items.length ? `${offset + 1}–${offset + data.items.length} of ${count(data.total)}` : `0 of ${count(data.total)}`}</span>
        <div className="flex gap-2">
          {offset > 0 ? <Button size="icon" asChild><a href={page(Math.max(0, offset - PAGE_SIZE))} aria-label="Previous page"><ArrowLeft size={16} /></a></Button>
            : <Button size="icon" disabled aria-label="Previous page"><ArrowLeft size={16} /></Button>}
          {offset + PAGE_SIZE < data.total ? <Button size="icon" asChild><a href={page(offset + PAGE_SIZE)} aria-label="Next page"><ArrowRight size={16} /></a></Button>
            : <Button size="icon" disabled aria-label="Next page"><ArrowRight size={16} /></Button>}
        </div>
      </div>}
    </Panel>
  </>
}

const detailTabs = ['Schema', 'Preview', 'Snapshots', 'Metadata'] as const

export function DatasetPageView({ schema, table, params, role }: {
  schema: string; table: string; params: URLSearchParams; role: Role
}) {
  const path = datasetPath(schema, table)
  const metadata = useResource<DatasetDetail>(path)
  const data = metadata.data
  const requestedTab = params.get('tab')
  const tab = detailTabs.find(name => name.toLowerCase() === requestedTab) ?? 'Schema'
  const snapshot = params.get('snapshot') ?? ''

  return <>
    <PageHeader title={table} description={data?.dataset.description || data?.dataset.fqn}
      action={<Refresh onClick={metadata.refresh} loading={metadata.loading} />}>
      <div className="title-prefix"><a className="back-link" href={href('/datasets')}><ArrowLeft size={15} />Data explorer</a>
        <Layer layer={schema} /></div>
    </PageHeader>
    {metadata.error && <Notice retry={metadata.refresh}>{metadata.error}</Notice>}
    {metadata.loading && !data && <Loading label="Loading dataset" />}
    {data && <>
      <div className="metrics-grid">
        <Metric label="Records" value={count(data.record_count)} icon={Layers3} />
        <Metric label="Partitions" value={count(data.partition_count)} icon={ListTree} />
        <Metric label="Files" value={count(data.file_count)} icon={FileText} />
        <Metric label="Storage" value={bytes(data.storage_bytes)} icon={HardDrive} />
      </div>
      <Panel>
        <nav className="tab-strip" aria-label="Dataset detail">
          {detailTabs.map(name => <a key={name} aria-current={tab === name ? 'page' : undefined}
            href={href(path, { tab: name.toLowerCase() })}>{name}</a>)}
        </nav>
        {tab === 'Schema' && <Schema data={data} />}
        {tab === 'Preview' && <Preview path={path} snapshot={snapshot} />}
        {tab === 'Snapshots' && <Snapshots data={data} path={path} allowRollback={role === 'admin'} />}
        {tab === 'Metadata' && <Metadata key={`${schema}.${table}`} data={data.dataset} path={path}
          canEdit={isEngineer(role)} refresh={metadata.refresh} />}
      </Panel>
    </>}
  </>
}

function Schema({ data }: { data: DatasetDetail }) {
  return <>
    {data.columns.length === 0 ? <Empty title="No columns found" /> : <div className="table-scroll"><table>
      <caption className="sr-only">Dataset schema</caption><thead><tr><th scope="col">Column</th><th scope="col">Data type</th><th scope="col">Comment</th></tr></thead>
      <tbody>{data.columns.map(column => <tr key={column.name}><td className="table-primary mono">{column.name}</td>
        <td><code>{column.type}</code></td><td>{column.comment ?? '—'}</td></tr>)}</tbody>
    </table></div>}
    {data.definition && <details className="definition"><summary>View table definition</summary><pre>{data.definition}</pre></details>}
  </>
}

function Preview({ path, snapshot }: { path: string; snapshot: string }) {
  const [limit, setLimit] = useState('25')
  const params = new URLSearchParams({ limit })
  if (snapshot) params.set('snapshot_id', snapshot)
  const preview = useResource<PreviewData>(`${path}/preview?${params}`)
  return <>
    <div className="section-toolbar"><div className="flex flex-wrap items-center gap-2">
      <strong>{snapshot ? 'Snapshot preview' : 'Current snapshot'}</strong>
      {snapshot && <><code className="wrap-anywhere">{snapshot}</code>
        <Button size="small" asChild><a href={href(path, { tab: 'preview' })}>Return to current</a></Button></>}
    </div><label className="inline-field">Row limit<select value={limit} onChange={event => setLimit(event.target.value)}>
      {['10', '25', '50', '100'].map(option => <option key={option}>{option}</option>)}
    </select></label></div>
    {preview.error && <div className="panel-inset"><Notice retry={preview.refresh}>{preview.error}</Notice></div>}
    {preview.loading && !preview.data && <Loading label="Loading row preview" />}
    {preview.data && <RecordsTable caption="Dataset sample rows" columns={preview.data.columns} rows={preview.data.rows} />}
  </>
}

function Snapshots({ data, path, allowRollback }: { data: DatasetDetail; path: string; allowRollback: boolean }) {
  const { dataset, snapshots } = data
  if (!snapshots.length) return <Empty title="No snapshots available" detail="Iceberg snapshots appear after data commits." icon={ArrowDownUp} />
  return <div className="table-scroll"><table><caption className="sr-only">Iceberg snapshots</caption><thead><tr>
    <th scope="col">Snapshot ID</th><th scope="col">Committed</th><th scope="col">Operation</th><th scope="col">Actions</th>
  </tr></thead><tbody>{snapshots.map(item => <tr key={item.snapshot_id}>
    <td className="mono">{item.snapshot_id}</td><td>{timestamp(item.committed_at)}</td><td><span className="tag">{item.operation}</span></td>
    <td><div className="flex gap-2">
      <Button asChild size="small"><a href={href(path, { tab: 'preview', snapshot: item.snapshot_id })}>Preview</a></Button>
      {allowRollback && <Button asChild variant="ghost" size="small"><a href={href('/maintenance', {
        schema: dataset.schema_name, table: dataset.table_name, snapshot: item.snapshot_id,
      })}>Rollback</a></Button>}
    </div></td>
  </tr>)}</tbody></table></div>
}

function Metadata({ data, path, canEdit, refresh }: { data: Dataset; path: string; canEdit: boolean; refresh: () => void }) {
  const api = useApi()
  const [editing, setEditing] = useState(false)
  const [saving, setSaving] = useState(false)
  const [message, setMessage] = useState<{ error: boolean; text: string } | null>(null)
  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setSaving(true)
    setMessage(null)
    const fields = new FormData(event.currentTarget)
    const read = (field: string) => fields.get(field)?.toString().trim() ?? ''
    try {
      await api(path, { method: 'PATCH', body: {
        description: read('description'), owner: read('owner') || null, classification: read('classification') || null,
        tags: read('tags').split(',').map(tag => tag.trim()).filter(Boolean),
      } })
      setEditing(false)
      setMessage({ error: false, text: 'Dataset metadata saved.' })
      refresh()
    } catch (error) { setMessage({ error: true, text: errorMessage(error) }) }
    finally { setSaving(false) }
  }

  return <section className="panel-inset stack">
    {message && <Notice variant={message.error ? 'error' : 'success'}>{message.text}</Notice>}
    {editing ? <form onSubmit={save} className="form-stack">
      <label>Description<textarea name="description" defaultValue={data.description} rows={4} maxLength={4000} /></label>
      <div className="form-row"><label>Owner<input name="owner" maxLength={100} defaultValue={data.owner ?? ''} /></label>
        <label>Classification<select name="classification" defaultValue={data.classification ?? ''}>
          <option value="">Unclassified</option>{['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'].map(item => <option key={item}>{item}</option>)}
        </select></label></div>
      <label>Tags<input name="tags" defaultValue={data.tags.join(', ')} placeholder="Separate tags with commas" /></label>
      <div className="flex gap-2"><Button type="submit" variant="primary" disabled={saving}>{saving ? 'Saving…' : 'Save metadata'}</Button>
        <Button disabled={saving} onClick={() => { setEditing(false); setMessage(null) }}>Cancel</Button></div>
    </form> : <><dl className="detail-list">
      <div><dt>Dataset</dt><dd className="mono">{data.fqn}</dd></div><div><dt>Description</dt><dd>{data.description || '—'}</dd></div>
      <div><dt>Owner</dt><dd>{data.owner ?? '—'}</dd></div><div><dt>Classification</dt><dd>{data.classification ?? '—'}</dd></div>
      <div><dt>Tags</dt><dd className="flex flex-wrap gap-1.5">{data.tags.length ? data.tags.map(tag => <span key={tag} className="tag">{tag}</span>) : '—'}</dd></div>
    </dl>{canEdit && <div><Button onClick={() => { setEditing(true); setMessage(null) }}>Edit metadata</Button></div>}</>}
  </section>
}
