import '@xyflow/react/dist/style.css'
import { Background, Controls, MarkerType, Position, ReactFlow, type Node, type Edge } from '@xyflow/react'
import { useMemo, type ReactNode } from 'react'

export interface GraphItem { id: string; column: number; label: ReactNode }
export interface GraphLink { id: string; source: string; target: string }

export function Graph({ items, links, selected, onSelect, name }: {
  items: GraphItem[]; links: GraphLink[]; selected: string | null; onSelect: (id: string) => void; name: string
}) {
  const nodes = useMemo(() => {
    const rowPerColumn = new Map<number, number>()
    return items.map<Node>(item => {
      const row = rowPerColumn.get(item.column) ?? 0
      rowPerColumn.set(item.column, row + 1)
      return {
        id: item.id,
        data: { label: item.label },
        position: { x: item.column * 250, y: row * 102 },
        sourcePosition: Position.Right,
        targetPosition: Position.Left,
        selected: selected === item.id,
        ariaLabel: item.id,
        draggable: false,
      }
    })
  }, [items, selected])
  const edges: Edge[] = links.map(link => {
    const highlighted = link.source === selected || link.target === selected
    const color = highlighted ? '#5145cd' : '#9da9ba'
    return {
      ...link, type: 'smoothstep', animated: false,
      markerEnd: { type: MarkerType.ArrowClosed, color }, style: { stroke: color, strokeWidth: highlighted ? 2 : 1.25 },
    }
  })
  return <div className="graph-canvas" aria-label={name}>
    <ReactFlow fitView fitViewOptions={{ padding: 0.16, maxZoom: 1 }} minZoom={0.25} maxZoom={1.5}
      nodes={nodes} edges={edges} nodesDraggable={false} nodesConnectable={false} edgesFocusable={false}
      onNodeClick={(_, node) => onSelect(node.id)} onSelectionChange={({ nodes: choices }) => {
        if (choices.length === 1 && selected !== choices[0].id) onSelect(choices[0].id)
      }} proOptions={{ hideAttribution: true }}>
      <Background gap={20} color="#d8dfea" /><Controls showInteractive={false} position="top-left" />
    </ReactFlow>
  </div>
}
