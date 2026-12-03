interface ChartPoint { key: string; label: string; value: number }

export function BarChart({ points, format, title, upperBound }: {
  points: ChartPoint[]; format: (value: number) => string; title: string; upperBound?: number
}) {
  if (points.length === 0) return null
  const minimum = Math.min(0, ...points.map(item => item.value))
  const maximum = Math.max(upperBound ?? 1, ...points.map(item => item.value))
  const span = maximum - minimum
  const zero = -minimum / span * 100
  const divisions = [1, .75, .5, .25, 0]
  const step = Math.max(1, Math.ceil(points.length / 6))

  return <figure className="bar-chart">
    <figcaption className="sr-only">{title}</figcaption>
    <div className="chart-frame" aria-hidden="true">
      <div className="chart-ticks">{divisions.map(value => <span key={value}>{format(minimum + span * value)}</span>)}</div>
      <div className="chart-main">
        <div className="chart-gridlines">{divisions.map(value => <i key={value} />)}</div>
        <div className="chart-columns">
          {points.map(item => <div className="chart-column" key={item.key}>
            <div className="chart-bar" title={`${item.label} · ${format(item.value)}`} style={{
              height: `${Math.abs(item.value) / span * 100}%`,
              bottom: `${item.value >= 0 ? zero : zero + item.value / span * 100}%`,
            }} />
          </div>)}
        </div>
        <div className="chart-labels">
          {points.map((item, index) => <span key={item.key}>{index % step === 0 ? item.label : ''}</span>)}
        </div>
      </div>
    </div>
    <details className="chart-data"><summary>View chart data</summary><div className="table-scroll">
      <table><thead><tr><th scope="col">Date</th><th scope="col">{title}</th></tr></thead>
        <tbody>{points.map(item => <tr key={item.key}><td>{item.label}</td><td>{format(item.value)}</td></tr>)}</tbody>
      </table></div></details>
  </figure>
}
