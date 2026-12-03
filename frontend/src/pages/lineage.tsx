import { ArrowDown, ArrowRight, ArrowUp, Database, GitFork, Search } from 'lucide-react'
import { useState } from 'react'
import { datasetPath, useResource } from '../api'
import { Graph, type GraphItem, type GraphLink } from '../graph'
import { href } from '../navigation'
import type { LineageData, LineageEdge, LineageNode } from '../types'
import { Button, Empty, Layer, Loading, Notice, PageHeader, Panel, Refresh } from '../ui'

function label(node: LineageNode) {
  return node.fqn.split('.').at(-1) ?? node.fqn
}

function Relation({ edges, selected, title }: { edges: LineageEdge[]; selected: string; title: string }) {
  const upstream = title === 'Upstream'
  const Icon = upstream ? ArrowUp : ArrowDown
  return <section className="lineage-relations"><h3><Icon size={15} />{title}</h3>
    {edges.length ? <ul>{edges.map((edge, index) => <li key={`${edge.upstream_fqn}-${edge.downstream_fqn}-${index}`}>
      <strong>{edge.upstream_fqn === selected ? edge.downstream_fqn : edge.upstream_fqn}</strong>
      <small>{edge.pipeline_name}</small>
      {edge.column_mappings.length > 0 && <details><summary>Column mappings</summary><pre>{JSON.stringify(edge.column_mappings, null, 2)}</pre></details>}
    </li>)}</ul> : <p className="subtle">No {title.toLowerCase()} datasets recorded.</p>}
  </section>
}

export default function Lineage() {
  const lineage = useResource<LineageData>('/lineage')
  const [selected, setSelected] = useState<string | null>(null)
  const [search, setSearch] = useState('')
  const nodes = lineage.data?.nodes ?? []
  const edges = lineage.data?.edges ?? []
  const matches = nodes.filter(node => node.fqn.toLowerCase().includes(search.trim().toLowerCase()))
  const related = new Set(matches.map(node => node.fqn))
  for (const edge of edges) {
    if (matches.some(node => node.fqn === edge.upstream_fqn)) related.add(edge.downstream_fqn)
    if (matches.some(node => node.fqn === edge.downstream_fqn)) related.add(edge.upstream_fqn)
  }
  const visible = nodes.filter(node => related.has(node.fqn))
  const current = visible.find(node => node.fqn === selected) ?? matches[0]
  const columns = new Map(['bronze', 'silver', 'gold', 'quarantine'].map((layer, index) => [layer, index]))
  const graphNodes: GraphItem[] = visible.map(node => ({ id: node.fqn, column: columns.get(node.layer.toLowerCase()) ?? 3,
    label: <div className="graph-label"><Database size={16} /><div><strong>{label(node)}</strong><Layer layer={node.layer} /></div></div>,
  }))
  const graphLinks: GraphLink[] = edges.filter(edge => related.has(edge.upstream_fqn) && related.has(edge.downstream_fqn))
    .map((edge, index) => ({ id: `${edge.upstream_fqn}-${edge.downstream_fqn}-${index}`, source: edge.upstream_fqn, target: edge.downstream_fqn }))
  const pathSegments = current?.fqn.split('.') ?? []

  return <>
    <PageHeader title="Data lineage" description="Trace datasets and transformations across the lakehouse."
      action={<Refresh onClick={lineage.refresh} loading={lineage.loading} />} />
    {lineage.error && <Notice retry={lineage.refresh}>{lineage.error}</Notice>}
    {lineage.loading && !lineage.data && <Loading label="Loading dataset lineage" />}
    {lineage.data && <div className="workspace-grid">
      <Panel title="Dependency graph" action={<label className="search-input compact-search"><Search size={16} />
        <span className="sr-only">Filter datasets in the graph</span>
        <input value={search} onChange={event => setSearch(event.target.value)} placeholder="Find dataset" />
      </label>}>
        {visible.length ? <Graph name="Dataset dependency graph" items={graphNodes} links={graphLinks}
          selected={current?.fqn ?? null} onSelect={setSelected} /> : <Empty title={search ? 'No matching datasets' : 'No lineage recorded'}
          detail={search ? 'Try a different dataset name.' : 'Pipeline lineage appears here as it is registered.'} icon={GitFork} />}
      </Panel>
      <Panel title="Dataset relationships">
        {current ? <div className="panel-inset stack">
          <div className="lineage-current"><Layer layer={current.layer} /><h3>{label(current)}</h3>
            {current.description && <p className="subtle">{current.description}</p>}
          </div>
          <Relation title="Upstream" selected={current.fqn} edges={edges.filter(edge => edge.downstream_fqn === current.fqn)} />
          <Relation title="Downstream" selected={current.fqn} edges={edges.filter(edge => edge.upstream_fqn === current.fqn)} />
          {pathSegments.length === 3 && <Button asChild><a href={href(datasetPath(pathSegments[1], pathSegments[2]))}>
            Open dataset <ArrowRight size={15} /></a></Button>}
        </div> : <Empty title="No dataset selected" />}
      </Panel>
    </div>}
  </>
}
