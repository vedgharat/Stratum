export const roles = ['admin', 'data_engineer', 'data_analyst', 'viewer'] as const
export type Role = typeof roles[number]

export interface User { username: string; role: Role }
export interface Session { token: string; user: User }

export interface TripDay { date: string; trips: number; revenue: number }
export interface OverviewData {
  datasets: number | null
  records: number | null
  storage_bytes: number | null
  latest_processed_at: string | null
  active_pipelines: number | null
  failed_pipelines: number | null
  quality_score: number | null
  processing_rows_per_second: number | null
  revenue_trend: TripDay[]
}

export interface Dataset {
  schema_name: string
  table_name: string
  table_type: string
  fqn: string
  description: string
  owner: string | null
  classification: string | null
  tags: string[]
}

export interface DatasetPage { items: Dataset[]; total: number }
export interface Column { name: string; type: string; comment?: string | null }
export interface Snapshot { snapshot_id: string; committed_at: string; operation: string }
export interface DatasetDetail {
  dataset: Dataset
  columns: Column[]
  snapshots: Snapshot[]
  partition_count: number | null
  file_count: number | null
  record_count: number | null
  storage_bytes: number | null
  definition: string
}
export interface PreviewData { columns: string[]; rows: unknown[][] }

export interface QuerySummary {
  id: string
  sql: string
  status: string
  stats: Record<string, unknown>
  truncated: boolean
  error: string | null
  created_at: string
}
export interface QueryResult extends QuerySummary { columns: Column[]; rows: unknown[][] }

export interface QualityResult {
  rule_id: string
  rule_name: string
  passed: boolean
  severity: string
  observed_value: unknown
  failed_records_count: number
}
export interface QualityRun {
  run_id: string
  dataset: string
  executed_at: string
  score_pct: number
  blocked: boolean
  results: QualityResult[]
}

export interface LineageNode { fqn: string; layer: string; description: string }
export interface LineageEdge {
  upstream_fqn: string
  downstream_fqn: string
  pipeline_name: string
  column_mappings: Record<string, unknown>[]
}
export interface LineageData { nodes: LineageNode[]; edges: LineageEdge[] }

export interface InfrastructureData {
  services: { name: string; status: string }[]
  spark_workers: { id: string; state: string; cores: number; memory: number; coresused: number | null; memoryused: number | null }[]
  kafka_offset_lag: number | null
  stream_rows_per_second: number | null
  stream_batch_seconds: number | null
}

export interface Pipeline { dag_id: string; description: string | null; is_paused: boolean }
export interface PipelineRun {
  dag_run_id: string
  state: string
  logical_date: string | null
  start_date: string | null
  end_date: string | null
}
export interface PipelineTask {
  task_id: string
  state: string | null
  try_number: number
  downstream_task_ids?: string[]
}
