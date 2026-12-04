import { Activity, ArrowUpRight, ChartNoAxesCombined, CircleAlert, Clock3, Database, Gauge, HardDrive, Layers3, ShieldCheck, SquareTerminal, Workflow } from 'lucide-react'
import { useState } from 'react'
import { useResource } from '../api'
import { Chart } from '../chart'
import { bytes, count, currency, duration, numberStat, percent, shortDay, timestamp } from '../format'
import { href } from '../navigation'
import type { OverviewData, QuerySummary, User } from '../types'
import { Button, DataTable, Empty, IconTile, Loading, Metric, Notice, PageHeader, Panel, Refresh, Status } from '../ui'

const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })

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
        {user.role !== 'viewer' && <Button variant="primary" asChild><a href={href('/sql')}><SquareTerminal size={16} aria-hidden="true" />SQL workspace</a></Button>}
      </>} />

    {overview.error && <Notice retry={overview.refresh}>{overview.error}</Notice>}
    {overview.loading && !data && <Loading label="Loading lakehouse overview" />}
    {data && <>
      <div className="metrics-grid">
        <Metric label="Datasets" value={count(data.datasets)} icon={Database} tone="cyan" />
        <Metric label="Gold trip records" value={count(data.records)} icon={Layers3} tone="violet" />
        <Metric label="Gold fact storage" value={bytes(data.storage_bytes)} icon={HardDrive} tone="amber" />
        <Metric label="Data quality" value={percent(data.quality_score)} icon={ShieldCheck} tone="green" />
      </div>

      <div className="overview-grid">
        <Panel title="Daily trip activity" icon={ChartNoAxesCombined} className="trend-panel" action={data.revenue_trend.length > 0 && <div className="segment" role="group" aria-label="Chart metric">
          <button type="button" aria-pressed={metric === 'revenue'} onClick={() => setMetric('revenue')}>Revenue</button>
          <button type="button" aria-pressed={metric === 'trips'} onClick={() => setMetric('trips')}>Trips</button>
        </div>}>
          {data.revenue_trend.length ? <>
            <div className="trend-summary" aria-live="polite">
              <strong>{metric === 'revenue' ? currency(data.revenue_trend.reduce((sum, day) => sum + day.revenue, 0))
                : count(data.revenue_trend.reduce((sum, day) => sum + day.trips, 0))}</strong>
              <span>Across {count(data.revenue_trend.length)} reported {data.revenue_trend.length === 1 ? 'day' : 'days'}</span>
            </div>
            <Chart variant="line" tone={metric === 'revenue' ? 'blue' : 'violet'}
              title={metric === 'revenue' ? 'Daily revenue' : 'Daily trips'} format={metric === 'revenue' ? currency : count}
              tickFormat={value => metric === 'revenue' ? (value < 0 ? '−$' : '$') + compact.format(Math.abs(value)) : compact.format(value)}
              points={data.revenue_trend.map(day => ({
                key: day.date, label: shortDay(day.date), detail: day.date, value: day[metric], time: Date.parse(day.date),
              }))} />
          </> : <Empty title="No trip activity yet" detail="Daily trip totals appear after the Gold pipeline publishes its first aggregates." icon={ChartNoAxesCombined} />}
        </Panel>

        <Panel title="Operations" icon={Activity} className="operations-panel" action={user.role === 'viewer' ? undefined :
          <Button size="small" variant="ghost" asChild><a href={href('/pipelines')}>Pipelines<ArrowUpRight size={15} aria-hidden="true" /></a></Button>}>
          <div className="operations-summary">
            <p>Pipeline activity · Last 24 hours</p>
            <dl className="operations-counts">
              <div><dt>Active pipelines</dt>
                <dd><IconTile icon={Workflow} size={15} tone="teal" />{count(data.active_pipelines)}</dd></div>
              <div><dt>Failed pipelines</dt>
                <dd><IconTile icon={CircleAlert} size={15} tone={data.failed_pipelines ? 'red' : 'blue'} />{count(data.failed_pipelines)}</dd></div>
            </dl>
          </div>
          <dl className="operations-list">
            <div><dt><IconTile icon={Clock3} size={15} tone="cyan" />Last data commit</dt><dd className="operation-timestamp">{timestamp(data.latest_processed_at)}</dd></div>
            <div><dt><IconTile icon={Gauge} size={15} tone="violet" />Batch throughput</dt><dd>{data.processing_rows_per_second == null
              ? '—' : count(data.processing_rows_per_second) + ' rows/s'}</dd></div>
            {user.role !== 'viewer' && <div><dt><IconTile icon={SquareTerminal} size={15} />Median query time</dt><dd>{duration(median)}</dd></div>}
          </dl>
        </Panel>
      </div>
    </>}

    {user.role !== 'viewer' && <Panel title="Recent queries" icon={SquareTerminal} className="recent-queries"
      action={<Button size="small" variant="ghost" asChild>
        <a href={href('/sql')}>Open workspace<ArrowUpRight size={15} aria-hidden="true" /></a></Button>}>
      {queries.error && <div className="panel-inset"><Notice retry={queries.refresh}>{queries.error}</Notice></div>}
      {queries.loading && !queries.data && <Loading label="Loading query history" />}
      {queries.data?.length === 0 && <Empty title="No queries executed" detail="Run a SQL statement to start your query history." icon={SquareTerminal} />}
      {!!queries.data?.length && <DataTable caption="Recent query executions" className="query-table">
        <thead><tr>
          <th scope="col">Statement</th><th scope="col">Status</th><th scope="col">Elapsed</th><th scope="col">Submitted</th>
        </tr></thead><tbody>{queries.data.map(query => <tr key={query.id}>
          <td><a className="table-primary query-cell" href={href('/sql', { query: query.id })} title={query.sql}>
            <IconTile className="table-icon" icon={SquareTerminal} tone="violet" size={15} /><code className="sql-truncate">{query.sql}</code>
          </a></td>
          <td><Status value={query.status} /></td><td>{duration(numberStat(query.stats, 'elapsedTimeMillis'))}</td>
          <td>{timestamp(query.created_at)}</td>
        </tr>)}</tbody>
      </DataTable>}
    </Panel>}
  </>
}
