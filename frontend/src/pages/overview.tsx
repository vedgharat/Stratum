import { ArrowUpRight, ChartNoAxesCombined, Clock3, Database, HardDrive, Layers3, Terminal, ShieldCheck } from 'lucide-react'
import { useState } from 'react'
import { useResource } from '../api'
import { BarChart } from '../chart'
import { bytes, count, currency, duration, numberStat, percent, shortDay, timestamp } from '../format'
import { href } from '../navigation'
import type { OverviewData, QuerySummary, User } from '../types'
import { Button, Empty, Loading, Metric, Notice, PageHeader, Panel, Refresh, Status } from '../ui'

export default function Overview({ user }: { user: User }) {
  const overview = useResource<OverviewData>('/overview')
  const queries = useResource<QuerySummary[]>(user.role === 'viewer' ? null : '/queries?limit=5')
  const [metric, setMetric] = useState<'revenue' | 'trips'>('revenue')
  const data = overview.data
  const queryTimes = (queries.data ?? []).filter(query => query.status === 'finished')
    .map(query => numberStat(query.stats, 'elapsedTimeMillis'))
    .filter((value): value is number => value !== null).sort((left, right) => left - right)
  const middle = Math.floor(queryTimes.length / 2)
  const median = queryTimes.length ? (queryTimes[Math.floor((queryTimes.length - 1) / 2)] + queryTimes[middle]) / 2 : null

  return <>
    <PageHeader title="Lakehouse overview" description="Dataset inventory, processing activity, and trip analytics."
      action={<><Refresh onClick={() => { overview.refresh(); queries.refresh() }} loading={overview.loading} />
        {user.role !== 'viewer' && <Button variant="primary" asChild><a href={href('/sql')}><Terminal size={16} />SQL workspace</a></Button>}
      </>} />

    {overview.error && <Notice retry={overview.refresh}>{overview.error}</Notice>}
    {overview.loading && !data && <Loading label="Loading lakehouse overview" />}
    {data && <>
      <div className="metrics-grid">
        <Metric label="Datasets" value={count(data.datasets)} icon={Database} />
        <Metric label="Gold trip records" value={count(data.records)} icon={Layers3} />
        <Metric label="Gold fact storage" value={bytes(data.storage_bytes)} icon={HardDrive} />
        <Metric label="Data quality" value={percent(data.quality_score)} icon={ShieldCheck} />
      </div>

      <div className="overview-grid">
        <Panel title="Daily trip activity" className="trend-panel" action={<div className="segment" aria-label="Chart metric">
          <button type="button" aria-pressed={metric === 'revenue'} onClick={() => setMetric('revenue')}>Revenue</button>
          <button type="button" aria-pressed={metric === 'trips'} onClick={() => setMetric('trips')}>Trips</button>
        </div>}>
          {data.revenue_trend.length ? <>
            <div className="trend-summary">
              <strong>{metric === 'revenue' ? currency(data.revenue_trend.reduce((sum, day) => sum + day.revenue, 0))
                : count(data.revenue_trend.reduce((sum, day) => sum + day.trips, 0))}</strong>
              <span>Across {count(data.revenue_trend.length)} reported {data.revenue_trend.length === 1 ? 'day' : 'days'}</span>
            </div>
            <BarChart title={metric === 'revenue' ? 'Daily revenue' : 'Daily trips'} format={metric === 'revenue' ? currency : count}
              points={data.revenue_trend.map(day => ({ key: day.date, label: shortDay(day.date), value: day[metric] }))} />
          </> : <Empty title="No trip activity yet" detail="Daily trip totals appear after the Gold pipeline publishes its first aggregates." icon={ChartNoAxesCombined} />}
        </Panel>

        <Panel title="Operations" className="operations-panel" action={user.role === 'viewer' ? undefined :
          <a className="icon-link" href={href('/pipelines')} aria-label="Open pipelines"><ArrowUpRight size={18} /></a>}>
          <dl className="operations-list">
            <div><dt><span className="operation-dot active" />Active pipelines</dt><dd>{count(data.active_pipelines)}</dd></div>
            <div><dt><span className="operation-dot failed" />Failed pipelines</dt><dd>{count(data.failed_pipelines)}</dd></div>
            <div><dt><Clock3 size={15} />Latest processed data</dt><dd>{timestamp(data.latest_processed_at)}</dd></div>
            <div><dt><Layers3 size={15} />Last batch throughput</dt><dd>{data.processing_rows_per_second == null
              ? '—' : count(data.processing_rows_per_second) + ' rows/s'}</dd></div>
            {user.role !== 'viewer' && <div><dt><Terminal size={15} />Recent median query time</dt><dd>{duration(median)}</dd></div>}
          </dl>
        </Panel>
      </div>
    </>}

    {user.role !== 'viewer' && <Panel title="Recent queries" action={<Button size="small" variant="ghost" asChild>
      <a href={href('/sql')}>Open workspace<ArrowUpRight size={15} /></a></Button>}>
      {queries.error && <div className="panel-inset"><Notice retry={queries.refresh}>{queries.error}</Notice></div>}
      {queries.loading && !queries.data && <Loading label="Loading query history" />}
      {queries.data?.length === 0 && <Empty title="No queries executed" detail="Run a SQL statement to start your query history." icon={Terminal} />}
      {!!queries.data?.length && <div className="table-scroll"><table>
        <caption className="sr-only">Recent query executions</caption><thead><tr>
          <th scope="col">Statement</th><th scope="col">Status</th><th scope="col">Elapsed</th><th scope="col">Submitted</th>
        </tr></thead><tbody>{queries.data.map(query => <tr key={query.id}>
          <td><a className="table-primary sql-truncate mono" href={href('/sql', { query: query.id })}>{query.sql}</a></td>
          <td><Status value={query.status} /></td><td>{duration(numberStat(query.stats, 'elapsedTimeMillis'))}</td>
          <td>{timestamp(query.created_at)}</td>
        </tr>)}</tbody>
      </table></div>}
    </Panel>}
  </>
}
