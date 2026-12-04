import { Activity, Database, ListChecks, Play, RotateCcw, Server, ShieldCheck, Wrench } from 'lucide-react'
import { lazy, Suspense, useState, type FormEvent } from 'react'
import { errorMessage, pipelinePath, segment, useApi, useResource } from '../api'
import { bytes, count, duration, isEngineer, roleLabels, timestamp } from '../format'
import { href, navigate } from '../navigation'
import { roles, type InfrastructureData, type Pipeline, type PipelineRun, type PipelineTask, type Role, type User } from '../types'
import { Button, DataTable, Empty, IconTile, Loading, Notice, PageHeader, Panel, Refresh, Status } from '../ui'

const Graph = lazy(() => import('../graph'))

export function Pipelines({ user, params }: { user: User; params: URLSearchParams }) {
  const api = useApi()
  const list = useResource<Pipeline[]>('/pipelines')
  const selected = params.get('dag') || list.data?.[0]?.dag_id
  const path = selected ? pipelinePath(selected) : null
  const runs = useResource<PipelineRun[]>(path)
  const runId = params.get('run')
  const runPath = path && runId ? path + '/' + segment(runId) : null
  const details = useResource<PipelineTask[]>(runPath ? runPath + '/tasks' : null)
  const [logTask, setLogTask] = useState('')
  const logs = useResource<{ content: string }>(runPath && logTask ? runPath + '/tasks/' + segment(logTask) + '/logs' : null)
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)

  async function start(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!path || !selected) return
    const raw = new FormData(event.currentTarget).get('config')?.toString() || '{}'
    setBusy(true)
    setMessage('')
    try {
      const conf = JSON.parse(raw)
      if (typeof conf !== 'object' || conf === null || Array.isArray(conf)) throw Error('Enter a JSON object.')
      const run = await api<PipelineRun>(path, { method: 'POST', body: { conf } })
      runs.refresh()
      navigate('/pipelines', { dag: selected, run: run.dag_run_id })
    } catch (error) { setMessage(errorMessage(error)) }
    finally { setBusy(false) }
  }

  async function retry() {
    if (!runPath) return
    setBusy(true)
    setMessage('')
    try {
      await api(runPath + '/retry', { method: 'POST' })
      runs.refresh()
      details.refresh()
    } catch (error) { setMessage(errorMessage(error)) }
    finally { setBusy(false) }
  }

  const tasks = details.data ?? []
  const taskIds = new Set(tasks.map(task => task.task_id))
  const taskLinks = tasks.flatMap(task => (task.downstream_task_ids ?? []).map(target => ({
    id: task.task_id + ':' + target, source: task.task_id, target,
  }))).filter(link => taskIds.has(link.target))
  return <>
    <PageHeader title="Pipelines" description="Manage and review Airflow runs."
      action={<Refresh onClick={() => { list.refresh(); runs.refresh(); details.refresh() }} loading={list.loading || runs.loading} />} />
    {list.error && <Notice retry={list.refresh}>{list.error}</Notice>}
    {list.loading && !list.data && <Loading label="Loading pipelines" />}
    {list.data?.length === 0 && <Panel><Empty title="No pipelines found" icon={Activity} /></Panel>}
    {selected && list.data && <div className="stack">
      <div className="pipeline-grid">
        <Panel title="Pipeline" action={<label className="inline-field"><span className="sr-only">Choose pipeline</span>
          <select value={selected} onChange={e => { setLogTask(''); navigate('/pipelines', { dag: e.target.value }) }}>
            {list.data.map(item => <option key={item.dag_id}>{item.dag_id}</option>)}
          </select></label>}>
          <div className="panel-inset"><p className="subtle">{list.data.find(item => item.dag_id === selected)?.description}</p>
            {isEngineer(user.role) && <form className="form-stack trigger-form" onSubmit={start}>
              <label>Run configuration<textarea name="config" className="mono" defaultValue="{}" rows={2} /></label>
              <Button type="submit" variant="primary" disabled={busy}><Play size={15} />Run pipeline</Button>
            </form>}
            {message && <div className="mt-3"><Notice>{message}</Notice></div>}
          </div>
        </Panel>
        <Panel title="Execution history">
          {runs.error && <div className="panel-inset"><Notice retry={runs.refresh}>{runs.error}</Notice></div>}
          {runs.loading && !runs.data && <Loading />}
          {runs.data?.length === 0 && <Empty title="No runs yet" />}
          {!!runs.data?.length && <DataTable caption="Pipeline execution history"><thead><tr>
            <th scope="col">Run</th><th scope="col">Status</th><th scope="col">Started</th><th scope="col">Finished</th></tr></thead>
            <tbody>{runs.data.map(run => <tr key={run.dag_run_id} className={runId === run.dag_run_id ? 'selected-row' : undefined}>
              <td><a className="table-primary mono" href={href('/pipelines', { dag: selected, run: run.dag_run_id })}
                onClick={() => setLogTask('')}>{run.dag_run_id}</a></td>
              <td><Status value={run.state} /></td><td>{timestamp(run.start_date)}</td><td>{timestamp(run.end_date)}</td>
            </tr>)}</tbody></DataTable>}
        </Panel>
      </div>
      {runId && <Panel title="Run tasks" icon={ListChecks} action={isEngineer(user.role) ? <Button onClick={() => void retry()} disabled={busy}>
        <RotateCcw size={15} />Retry failed tasks</Button> : undefined}>
        {details.error && <div className="panel-inset"><Notice retry={details.refresh}>{details.error}</Notice></div>}
        {details.loading && !details.data && <Loading />}
        {!!taskLinks.length && <Suspense fallback={<div className="graph-canvas graph-loading"><Loading label="Loading task graph" /></div>}>
          <Graph key={runPath} name="Task dependencies" links={taskLinks}
            items={tasks.map(task => ({ id: task.task_id,
              label: <div className="graph-label"><IconTile icon={ListChecks} tone="violet" size={18} />
                <div><strong title={task.task_id}>{task.task_id}</strong><Status value={task.state} /></div>
              </div> }))}
            selected={logTask} onSelect={setLogTask} />
        </Suspense>}
        {!!tasks.length && <DataTable caption="Pipeline run tasks"><thead><tr>
          <th scope="col">Task</th><th scope="col">Status</th><th scope="col">Attempt</th>{isEngineer(user.role) && <th scope="col">Log</th>}</tr></thead>
          <tbody>{tasks.map(task => <tr key={task.task_id}><td>{task.task_id}</td><td><Status value={task.state} /></td><td>{task.try_number}</td>
            {isEngineer(user.role) && <td><Button size="small" aria-pressed={logTask === task.task_id} onClick={() => setLogTask(task.task_id)}>View log</Button></td>}</tr>)}</tbody>
        </DataTable>}
        {isEngineer(user.role) && logs.error && <div className="panel-inset"><Notice retry={logs.refresh}>{logs.error}</Notice></div>}
        {isEngineer(user.role) && logs.loading && <Loading label="Loading task log" small />}
        {isEngineer(user.role) && logs.data && <pre className="log-output" tabIndex={0} aria-label={`Log for ${logTask}`}>{logs.data.content}</pre>}
      </Panel>}
    </div>}
  </>
}

export function Maintenance({ user, params }: { user: User; params: URLSearchParams }) {
  const api = useApi()
  const snapshot = params.get('snapshot') ?? ''
  const [action, setAction] = useState(snapshot && user.role === 'admin' ? 'rollback' : 'compact')
  const [error, setError] = useState('')
  const [run, setRun] = useState<PipelineRun | null>(null)
  const [busy, setBusy] = useState(false)
  const schema = params.get('schema')
  const table = params.get('table')
  const target = schema && table ? 'nessie.' + schema + '.' + table : ''
  const changesHistory = action === 'rollback' || action === 'expire_metadata'

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const fields = new FormData(event.currentTarget)
    setError('')
    setRun(null)
    setBusy(true)
    try {
      const conf = {
        table: fields.get('table'), action,
        ...(action === 'rollback' && { snapshot_id: fields.get('snapshot') }),
        ...(action === 'expire_metadata' && {
          expire_hours: Number(fields.get('expire-hours')),
          retain_last: Number(fields.get('retain-last')),
        }),
      }
      setRun(await api<PipelineRun>(pipelinePath('iceberg_maintenance'), { method: 'POST', body: { conf } }))
    } catch (problem) { setError(errorMessage(problem)) }
    finally { setBusy(false) }
  }

  return <>
    <PageHeader title="Lakehouse maintenance" description="Run Iceberg operations through Airflow." />
    <Panel title="Table operation" className="maintenance-panel" action={<Wrench size={18} />}>
      <div className="panel-inset"><form className="form-stack" onSubmit={submit}>
        {error && <Notice>{error}</Notice>}
        {run && <Notice variant="success"><a href={href('/pipelines', { dag: 'iceberg_maintenance', run: run.dag_run_id })}>
          Maintenance queued. View execution.</a></Notice>}
        <div className="form-row"><label>Table<input className="mono" name="table" defaultValue={target}
          placeholder="nessie.gold.fact_trips" required /></label>
        <label>Operation<select value={action} onChange={e => setAction(e.target.value)}>
          <option value="compact">Compact data files</option>
          {user.role === 'admin' && <>
            <option value="rollback">Roll back to a snapshot</option>
            <option value="expire_metadata">Expire old snapshot metadata</option>
          </>}
        </select></label></div>
        {action === 'rollback' && <><label>Snapshot ID<input name="snapshot" inputMode="numeric" pattern="[0-9]+" defaultValue={snapshot} required /></label>
          <label className="checkbox-label"><input type="checkbox" required />I confirm the catalog table should point to this snapshot.</label></>}
        {action === 'expire_metadata' && <>
          <div className="form-row">
            <label>Minimum age in hours<input name="expire-hours" type="number" min="0" defaultValue="168" required /></label>
            <label>Minimum snapshots to keep<input name="retain-last" type="number" min="1" defaultValue="5" required /></label>
          </div>
          <label className="checkbox-label"><input type="checkbox" required />I confirm shortening this table’s time-travel history.</label>
        </>}
        <Button type="submit" variant={changesHistory ? 'danger' : 'primary'} disabled={busy}>Queue operation</Button>
      </form></div>
    </Panel>
  </>
}

export function Infrastructure() {
  const status = useResource<InfrastructureData>('/infrastructure')
  return <>
    <PageHeader title="Infrastructure" description="Service health and registered Spark workers."
      action={<Refresh onClick={status.refresh} loading={status.loading} />} />
    {status.error && <Notice retry={status.refresh}>{status.error}</Notice>}
    {status.loading && !status.data && <Loading />}
    {status.data && <div className="secondary-grid">
      <Panel title="Services" action={<Server size={18} />}>
        <dl className="operations-list">{status.data.services.map(item => <div key={item.name}>
          <dt><IconTile icon={Server} tone="cyan" size={15} />{item.name}</dt><dd><Status value={item.status} /></dd>
        </div>)}</dl>
      </Panel>
      <div className="stack">
        <Panel title="Spark workers" action={<Database size={18} />}>
          {status.data.spark_workers.length === 0 ? <Empty title="No registered workers" /> : <DataTable caption="Spark workers">
            <thead><tr><th scope="col">Worker</th><th scope="col">Status</th><th scope="col">Cores in use</th><th scope="col">Memory in use</th></tr></thead>
            <tbody>{status.data.spark_workers.map(worker => <tr key={worker.id}>
              <td className="mono">{worker.id}</td><td><Status value={worker.state} /></td>
              <td>{count(worker.coresused ?? null)} / {worker.cores}</td>
              <td>{bytes(worker.memoryused == null ? null : worker.memoryused * 1024 ** 2)} / {bytes(worker.memory * 1024 ** 2)}</td>
            </tr>)}</tbody>
          </DataTable>}
        </Panel>
        <Panel title="Kafka stream">
          <dl className="operations-list">
            <div><dt>Maximum partition offset lag</dt><dd>{count(status.data.kafka_offset_lag ?? null)}</dd></div>
            <div><dt>Last microbatch rate</dt><dd>{status.data.stream_rows_per_second == null
              ? '—' : count(status.data.stream_rows_per_second) + ' rows/s'}</dd></div>
            <div><dt>Last microbatch duration</dt><dd>{duration(status.data.stream_batch_seconds == null
              ? null : status.data.stream_batch_seconds * 1000)}</dd></div>
          </dl>
        </Panel>
      </div>
    </div>}
  </>
}

export function UserManagement({ user }: { user: User }) {
  const api = useApi()
  const users = useResource<User[]>('/users')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  async function change(name: string, role: Role) {
    setError('')
    try {
      await api('/users/' + segment(name), { method: 'PATCH', body: { role } })
      users.refresh()
    } catch (problem) { setError(errorMessage(problem)) }
  }

  async function create(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const form = event.currentTarget
    const data = Object.fromEntries(new FormData(form))
    setError('')
    setBusy(true)
    try {
      await api('/users', { method: 'POST', body: data })
      form.reset()
      users.refresh()
    } catch (problem) { setError(errorMessage(problem)) }
    finally { setBusy(false) }
  }

  return <>
    <PageHeader title="Users" description="Manage local accounts and workspace roles." />
    {error && <Notice>{error}</Notice>}
    {users.error && <Notice retry={users.refresh}>{users.error}</Notice>}
    <div className="secondary-grid">
      <Panel title="Accounts" action={<ShieldCheck size={18} />}>
        {users.loading && !users.data && <Loading />}
        {users.data && <DataTable caption="Workspace accounts"><thead><tr><th scope="col">Username</th><th scope="col">Role</th></tr></thead>
          <tbody>{users.data.map(account => <tr key={account.username}><td><div className="account-cell">
            <span className="initial" aria-hidden="true">{account.username.slice(0, 1).toUpperCase()}</span>
            <span className="table-primary">{account.username}</span>
          </div></td>
            <td>{account.username === user.username ? roleLabels[account.role] : <select
              aria-label={'Role for ' + account.username} value={account.role} onChange={e => void change(account.username, e.target.value as Role)}>
              {roles.map(role => <option key={role} value={role}>{roleLabels[role]}</option>)}</select>}</td>
          </tr>)}</tbody></DataTable>}
      </Panel>
      <Panel title="Create account"><div className="panel-inset"><form className="form-stack" onSubmit={create}>
        <label>Username<input name="username" required maxLength={64} autoComplete="off" /></label>
        <label>Password<input name="password" type="password" minLength={12} maxLength={256} required autoComplete="new-password" /></label>
        <label>Role<select name="role" defaultValue="viewer">{roles.map(role => <option key={role} value={role}>{roleLabels[role]}</option>)}</select></label>
        <Button type="submit" variant="primary" disabled={busy}>Create account</Button>
      </form></div></Panel>
    </div>
  </>
}
