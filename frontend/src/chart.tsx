import { ChevronDown, Table2 } from 'lucide-react'
import { useEffect, useRef, useState, type KeyboardEvent } from 'react'
import { DataTable, Status } from './ui'

interface ChartPoint { key: string; label: string; value: number; detail?: string; time?: number; blocked?: boolean }
interface PlotPoint extends ChartPoint { x: number; y: number }

const dayInMilliseconds = 86_400_000

function verticalScale(points: ChartPoint[], upperBound = 0) {
  const values = points.map(point => point.value)
  const minimum = Math.min(0, ...values)
  const maximum = Math.max(upperBound, 0, ...values)
  const roughStep = Math.max(1, (maximum - minimum) / 4)
  const magnitude = 10 ** Math.floor(Math.log10(roughStep))
  const increments = magnitude === 1 ? [1, 2, 5, 10] : [1, 2, 2.5, 5, 10]
  const step = (increments.find(unit => unit * magnitude >= roughStep) ?? 10) * magnitude
  const bottom = Math.floor(minimum / step)
  const top = Math.max(bottom + 1, Math.ceil(maximum / step))
  return {
    ticks: Array.from({ length: top - bottom + 1 }, (_, index) => (top - index) * step),
    position: (value: number) => ((top - value / step) / (top - bottom)) * 100,
  }
}

function lineSegments(points: PlotPoint[], times: number[] | null) {
  const segments: PlotPoint[][] = []
  points.forEach((point, index) => {
    // A gap in the daily report has no measured value to connect.
    if (index === 0 || (times && times[index] - times[index - 1] > dayInMilliseconds)) segments.push([])
    segments[segments.length - 1].push(point)
  })
  return segments.filter(segment => segment.length > 1)
}

function visibleLabels(points: PlotPoint[], width: number) {
  const first = points[0]
  const last = points[points.length - 1]
  const labels = [first]
  const spacing = width ? 72 / width * 100 : 100
  for (const point of points.slice(1, -1)) {
    if (point.x - labels[labels.length - 1].x >= spacing && last.x - point.x >= spacing) labels.push(point)
  }
  if (last !== first && last.x - first.x >= spacing) labels.push(last)
  return labels
}

function moveFocus(event: KeyboardEvent<HTMLButtonElement>, index: number, size: number) {
  const positions: Record<string, number> = {
    ArrowLeft: Math.max(0, index - 1),
    ArrowRight: Math.min(size - 1, index + 1),
    Home: 0,
    End: size - 1,
  }
  if (!Object.hasOwn(positions, event.key)) return
  event.preventDefault()
  event.currentTarget.parentElement?.querySelectorAll('button')[positions[event.key]]?.focus()
}

export function Chart({ points, format, title, upperBound, tickFormat = format, variant = 'bar', tone = 'blue' }: {
  points: ChartPoint[]; format: (value: number) => string; title: string; upperBound?: number
  tickFormat?: (value: number) => string; variant?: 'bar' | 'line'; tone?: 'blue' | 'violet' | 'teal'
}) {
  const plot = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(0)
  const [hovered, setHovered] = useState<number | null>(null)
  const [focused, setFocused] = useState<number | null>(null)
  const hasPoints = points.length > 0

  useEffect(() => {
    if (!hasPoints || !plot.current) return
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width))
    observer.observe(plot.current)
    return () => observer.disconnect()
  }, [hasPoints])

  if (!hasPoints) return null

  const isLine = variant === 'line'
  const scale = verticalScale(points, upperBound)
  const baseline = scale.position(0)
  const times = points.map(point => point.time ?? NaN)
  const timeScale = isLine && times.length > 1 && times.every((time, index) =>
    Number.isFinite(time) && (index === 0 || time > times[index - 1]))
  const values = points.map((point, index) => {
    let x = (index + .5) / points.length
    if (timeScale) x = (times[index] - times[0]) / (times[times.length - 1] - times[0])
    else if (isLine && points.length > 1) x = index / (points.length - 1)
    return { ...point, x: x * 100, y: scale.position(point.value) }
  })
  const labels = visibleLabels(values, width)
  const active = values[hovered ?? focused ?? -1]
  const showsGate = points.some(point => point.blocked !== undefined)

  return <figure className="chart" data-tone={tone}>
    <figcaption className="sr-only">{title}</figcaption>
    {showsGate && <ul className="chart-key" aria-label="Validation gate">
      <li><i aria-hidden="true" />Clear</li>
      <li><i data-blocked aria-hidden="true" />Blocked</li>
    </ul>}
    <div className="chart-frame">
      <div className="chart-ticks" aria-hidden="true">{scale.ticks.map(tick =>
        <span key={tick} style={{ top: scale.position(tick) + '%' }}>{tickFormat(tick)}</span>)}</div>
      <div className="chart-main">
        <div className="chart-plot" ref={plot}>
          <div className="chart-gridlines" aria-hidden="true">{scale.ticks.map(tick =>
            <i key={tick} data-axis={tick === 0 || undefined} style={{ top: scale.position(tick) + '%' }} />)}</div>
          {isLine && <svg className="chart-line" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
            {lineSegments(values, timeScale ? times : null).map(segment => {
              const line = segment.map(({ x, y }) => `${x.toFixed(3)},${y.toFixed(3)}`).join(' ')
              return <g key={segment[0].key}>
                <polygon className="chart-area" points={`${segment[0].x},${baseline} ${line} ${segment[segment.length - 1].x},${baseline}`} />
                <polyline className="chart-path" points={line} vectorEffect="non-scaling-stroke" />
              </g>
            })}
          </svg>}
          {isLine ? <div className="chart-marks" aria-hidden="true">
            {values.map(item => <i className="chart-point" key={item.key} data-active={active === item || undefined}
              style={{ left: item.x + '%', top: item.y + '%' }} />)}
          </div> : <div className="chart-bars" aria-hidden="true">
            {values.map(item => <div key={item.key}><i className="chart-bar"
              data-active={active === item || undefined} data-blocked={item.blocked || undefined}
              style={{ height: Math.abs(item.y - baseline) + '%', top: Math.min(item.y, baseline) + '%' }} /></div>)}
          </div>}
          {active && <div className="chart-cursor" style={{ left: active.x + '%' }} aria-hidden="true" />}
          <div className="chart-interaction" role="group" aria-label={title + ' data points. Use the arrow keys to explore.'}
            onPointerLeave={() => setHovered(null)} onBlur={event => {
              if (!event.currentTarget.contains(event.relatedTarget)) setFocused(null)
            }}>
            {values.map((item, index) => {
              const start = index === 0 ? 0 : (values[index - 1].x + item.x) / 2
              const end = index === values.length - 1 ? 100 : (item.x + values[index + 1].x) / 2
              return <button type="button" key={item.key} tabIndex={index === (focused ?? 0) ? 0 : -1}
                aria-label={`${item.detail ?? item.label}: ${format(item.value)}${item.blocked ? ', gate blocked' : ''}`}
                style={{ left: start + '%', width: (end - start) + '%' }}
                onPointerEnter={event => { if (event.pointerType === 'mouse') setHovered(index) }}
                onFocus={() => setFocused(index)} onClick={event => event.currentTarget.focus({ preventScroll: true })}
                onKeyDown={event => { setHovered(null); moveFocus(event, index, values.length) }} />
            })}
          </div>
          {active && <div className="chart-tooltip" aria-hidden="true" data-below={active.y < 35 || undefined} style={{
            left: `clamp(0px, calc(${active.x}% - var(--tooltip-width) / 2), calc(100% - var(--tooltip-width)))`,
            top: active.y + '%',
          }}>
            <span>{active.detail ?? active.label}</span>
            <strong>{format(active.value)}{active.blocked && <small>Blocked</small>}</strong>
          </div>}
        </div>
        <div className="chart-labels" aria-hidden="true">
          {labels.map(item => <span key={item.key} data-align={item.x < 8 ? 'start' : item.x > 92 ? 'end' : undefined}
            style={{ left: item.x + '%' }}>{item.label}</span>)}
        </div>
      </div>
    </div>
    <details className="chart-data"><summary><Table2 size={15} aria-hidden="true" />View chart data<ChevronDown size={14} aria-hidden="true" /></summary>
      <DataTable caption={title}><thead><tr>
        <th scope="col">Date</th><th scope="col">{title}</th>{showsGate && <th scope="col">Gate</th>}
      </tr></thead><tbody>{points.map(item => <tr key={item.key}>
        <td>{item.detail ?? item.label}</td><td>{format(item.value)}</td>
        {showsGate && <td><Status value={item.blocked == null ? null : item.blocked ? 'blocked' : 'clear'} /></td>}
      </tr>)}</tbody>
      </DataTable>
    </details>
  </figure>
}
