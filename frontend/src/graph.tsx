import '@xyflow/react/dist/style.css'
import { Background, Controls, Handle, MarkerType, Position, ReactFlow, type Node, type NodeProps, type Edge, type NodeSelectionChange } from '@xyflow/react'
import { useMemo, type ReactNode } from 'react'

export interface GraphItem { id: string; column?: number; label: ReactNode }
export interface GraphLink { id: string; source: string; target: string }

type DependencyNode = Node<{ label: ReactNode; incoming: boolean; outgoing: boolean }, 'dependency'>

function DependencyNodeView({ data }: NodeProps<DependencyNode>) {
  return <>
    {data.incoming && <Handle type="target" position={Position.Left} isConnectable={false} />}
    {data.label}
    {data.outgoing && <Handle type="source" position={Position.Right} isConnectable={false} />}
  </>
}

const nodeTypes = { dependency: DependencyNodeView }
const fitViewOptions = { padding: .14, maxZoom: 1 }

function dependencyColumns(items: GraphItem[], links: GraphLink[]) {
  const remainingParents = new Map(items.map(item => [item.id, 0]))
  const columns = new Map(items.map(item => [item.id, item.column ?? 0]))
  const children = new Map<string, string[]>()

  for (const { source, target } of links) {
    remainingParents.set(target, (remainingParents.get(target) ?? 0) + 1)
    const targets = children.get(source) ?? []
    targets.push(target)
    children.set(source, targets)
  }

  const ready = items.filter(item => remainingParents.get(item.id) === 0).map(item => item.id)
  for (let index = 0; index < ready.length; index++) {
    const source = ready[index]
    for (const target of children.get(source) ?? []) {
      columns.set(target, Math.max(columns.get(target) ?? 0, (columns.get(source) ?? 0) + 1))
      const remaining = (remainingParents.get(target) ?? 0) - 1
      remainingParents.set(target, remaining)
      if (remaining === 0) ready.push(target)
    }
  }
  return columns
}

export default function Graph({ items, links, selected, onSelect, name }: {
  items: GraphItem[]; links: GraphLink[]; selected: string | null; onSelect: (id: string) => void; name: string
}) {
  const { nodes, edges } = useMemo(() => {
    const ids = new Set(items.map(item => item.id))
    const validLinks = links.filter(link => ids.has(link.source) && ids.has(link.target))
    const incoming = new Set(validLinks.map(link => link.target))
    const outgoing = new Set(validLinks.map(link => link.source))
    const ranks = dependencyColumns(items, validLinks)
    const columns = new Map<number, GraphItem[]>()
    for (const item of items) {
      const column = ranks.get(item.id) ?? 0
      const group = columns.get(column) ?? []
      group.push(item)
      columns.set(column, group)
    }
    const nodes = [...columns].flatMap(([column, group]) =>
      group.map<DependencyNode>((item, row) => ({
        id: item.id,
        type: 'dependency',
        ariaLabel: item.id,
        data: { label: item.label, incoming: incoming.has(item.id), outgoing: outgoing.has(item.id) },
        position: { x: column * 216, y: (row - (group.length - 1) / 2) * 92 },
        selected: selected === item.id,
      })))

    const edges = validLinks.map<Edge>(link => {
      const highlighted = link.source === selected || link.target === selected
      const color = highlighted ? 'var(--accent)' : 'var(--graph-edge)'
      return {
        ...link, type: 'smoothstep', selectable: false,
        markerEnd: { type: MarkerType.ArrowClosed, color, width: 15, height: 15 },
        style: { stroke: color, strokeWidth: highlighted ? 2 : 1.25 },
      }
    })
    return { nodes, edges }
  }, [items, links, selected])

  return <div className="graph-canvas" role="region" aria-label={name}>
    <ReactFlow fitView fitViewOptions={fitViewOptions} minZoom={0.2} maxZoom={1.5}
      nodes={nodes} edges={edges} nodeTypes={nodeTypes} nodesDraggable={false} nodesConnectable={false}
      zoomOnScroll={false} preventScrolling={false} deleteKeyCode={null}
      onNodesChange={changes => {
        const choice = changes.find((change): change is NodeSelectionChange => change.type === 'select' && change.selected)
        if (choice) onSelect(choice.id)
      }} proOptions={{ hideAttribution: true }}>
      <Background gap={18} size={1.2} color="var(--chart-axis)" />
      <Controls aria-label="Graph controls" showInteractive={false} position="bottom-left" />
    </ReactFlow>
  </div>
}
