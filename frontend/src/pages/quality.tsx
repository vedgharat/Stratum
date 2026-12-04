import { ChartColumn, CheckCircle2, ShieldCheck } from 'lucide-react'
import { useState } from 'react'
import { useResource } from '../api'
import { Chart } from '../chart'
import { count, displayCell, percent, shortDay, timestamp } from '../format'
import type { QualityRun } from '../types'
import { DataTable, Empty, Loading, Notice, PageHeader, Panel, Refresh, Status } from '../ui'

export default function Quality() {
  const runs = useResource<QualityRun[]>('/quality')
  const [dataset, setDataset] = useState('')
  const [selected, setSelected] = useState<string | null>(null)
  const datasets = [...new Set((runs.data ?? []).map(run => run.dataset))].sort()
  const recent = [...(runs.data ?? [])].filter(run => !dataset || run.dataset === dataset)
    .sort((left, right) => Date.parse(right.executed_at) - Date.parse(left.executed_at))
  const current = recent.find(run => run.run_id === selected) ?? recent[0]

  return <>
    <PageHeader title="Data quality" description="Inspect validation history and rule-level results."
      action={<Refresh onClick={runs.refresh} loading={runs.loading} />} />
    {runs.error && <Notice retry={runs.refresh}>{runs.error}</Notice>}
    {runs.loading && !runs.data && <Loading label="Loading validation runs" />}
    {runs.data?.length === 0 && <Panel><Empty title="No validation runs yet" detail="Quality results appear after a pipeline publishes its first validation report." icon={ShieldCheck} /></Panel>}
    {!!runs.data?.length && <>
      <Panel title="Quality score history" icon={ChartColumn} className="quality-history" action={<label className="inline-field">Dataset
        <select value={dataset} onChange={event => { setDataset(event.target.value); setSelected(null) }}>
          <option value="">All datasets</option>{datasets.map(item => <option key={item}>{item}</option>)}
        </select></label>}>
        <Chart key={dataset} title="Validation score" tone="teal" upperBound={100} format={percent} points={recent.slice(0, 15).reverse().map(run => ({
          key: `${run.dataset}-${run.run_id}`, label: shortDay(run.executed_at), detail: timestamp(run.executed_at),
          value: run.score_pct, blocked: run.blocked,
        }))} />
      </Panel>
      <div className="secondary-grid quality-grid">
        <Panel title="Validation runs"><DataTable caption="Validation run history">
          <thead><tr><th scope="col">Dataset</th><th scope="col">Score</th><th scope="col">Gate</th></tr></thead>
          <tbody>{recent.map(run => <tr key={`${run.dataset}-${run.run_id}`} className={run === current ? 'selected-row' : undefined}>
            <td><button type="button" className="table-primary table-button" aria-pressed={run === current} onClick={() => setSelected(run.run_id)}>
              {run.dataset}<small>{timestamp(run.executed_at)}</small></button></td>
            <td>{percent(run.score_pct)}</td><td><Status value={run.blocked ? 'blocked' : 'clear'} /></td>
          </tr>)}</tbody>
        </DataTable></Panel>
        {current && <Panel title="Rule results" description={`${current.dataset} · ${timestamp(current.executed_at)}`}>
          {current.results.length === 0 ? <Empty title="No rule results reported" icon={CheckCircle2} /> : <DataTable caption="Validation rule results" className="quality-rules-table">
            <thead><tr>
              <th scope="col">Rule</th><th scope="col">Outcome</th><th scope="col">Observed</th><th scope="col">Failed records</th>
            </tr></thead><tbody>{current.results.map(rule => <tr key={rule.rule_id}>
              <td><strong className="table-primary">{rule.rule_name}</strong><small className="table-secondary">{rule.severity}</small></td>
              <td><Status value={rule.passed ? 'passed' : 'failed'} /></td>
              <td><span className="cell-content" title={displayCell(rule.observed_value)}>{displayCell(rule.observed_value)}</span></td>
              <td>{count(rule.failed_records_count)}</td></tr>)}</tbody>
          </DataTable>}
        </Panel>}
      </div>
    </>}
  </>
}
