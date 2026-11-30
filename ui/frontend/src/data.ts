export const methods = [
  { id: 'mongodb', label: 'MongoDB', color: '#67e8a9', engine: 'Document database' },
  { id: 'mapreduce', label: 'MapReduce', color: '#72aaff', engine: 'Hadoop jobs' },
  { id: 'pig', label: 'Pig', color: '#f8c66a', engine: 'Pig Latin' },
  { id: 'hive', label: 'Hive', color: '#ba9cff', engine: 'HiveQL' },
] as const;
export type Method = typeof methods[number]['id'];
export const stages = [
  { key: 'load', label: 'Load', color: '#59d8f5' },
  { key: 'parse', label: 'Parse & batch', color: '#72aaff' },
  { key: 'q1_daily_traffic', label: 'Q1', color: '#9b8bfa' },
  { key: 'q2_top_resources', label: 'Q2', color: '#d596ef' },
  { key: 'q3_hourly_errors', label: 'Q3', color: '#f8c66a' },
  { key: 'result_load', label: 'Save to MySQL', color: '#67e8a9' },
] as const;
export type Health = { id: Method; label: string; state: string; message: string };
export type Dataset = { id: string; label: string; expected: number; batch_size: number;
  filenames: string[]; available: boolean };
export type Cell = string | number;
export type DataRow = Record<string, Cell>;
export type Run = {
  run_id: number; pipeline_name: Method; dataset: string | null; batch_size: number;
  total_records: Cell; malformed_records: Cell; total_batches: number; avg_batch_size: number;
  runtime_seconds: number; status: string; started_at: string; stages?: Metric[]; result_hash?: string;
};
export type Metric = { stage_name: string; runtime_seconds: number; output_rows: Cell };
export type Event = { type: string; stage?: string; seconds?: number; output_rows?: number; at: number };
export type Job = {
  id: string; pipeline: Method; dataset: string; batch_size: number; created_at: number;
  status: string; stage: string | null; run_id: number | null; error: string | null; events: Event[];
};
export type Query = 'q1' | 'q2' | 'q3' | 'batches';

export const method = (id: Method) => methods.find((m) => m.id === id) ?? methods[0];
export const datasetLabel = (id: string | null) => id === 'nasa' ? 'NASA archives' :
  id === 'fixture' ? 'Quick test fixture' : 'Dataset unknown';
export const count = (value: Cell | undefined, places = 0): string => value === undefined ? '—'
  : typeof value === 'string' ? (/^-?\d+$/.test(value) ? BigInt(value).toLocaleString('en-US') : value)
    : value.toLocaleString('en-US', { maximumFractionDigits: places });
export const seconds = (value: number | undefined) => value === undefined ? '—' : `${value.toFixed(value < 1 ? 3 : 1)} s`;
export const statusLabel = (value: string) => value === 'success' ? 'Complete' :
  value.charAt(0).toUpperCase() + value.slice(1).replaceAll('_', ' ');

export async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(`/api${path}`, options);
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(typeof error.detail === 'string' ? error.detail : 'The local dashboard API is unavailable.');
  }
  return response.json() as Promise<T>;
}
