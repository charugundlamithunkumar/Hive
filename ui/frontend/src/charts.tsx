import { useEffect, useRef } from 'react';
import { init, use, type EChartsCoreOption, type EChartsType } from 'echarts/core';
import { BarChart, HeatmapChart } from 'echarts/charts';
import { GridComponent, TooltipComponent, LegendComponent, VisualMapComponent, AriaComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { count, method, seconds, stages, type DataRow, type Query, type Run } from './data';

use([BarChart, HeatmapChart, GridComponent, TooltipComponent, LegendComponent, VisualMapComponent, AriaComponent, CanvasRenderer]);

export function Chart({ label, option, onSelect }: {
  label: string; option: EChartsCoreOption; onSelect?: (key: string) => void;
}) {
  const host = useRef<HTMLDivElement>(null);
  const chart = useRef<EChartsType | null>(null);
  useEffect(() => {
    if (!host.current) return;
    const element = host.current;
    const instance = init(element);
    chart.current = instance;
    const observer = new ResizeObserver(() => instance.resize());
    observer.observe(element);
    return () => { observer.disconnect(); instance.dispose(); chart.current = null; };
  }, []);
  useEffect(() => {
    const instance = chart.current;
    if (!instance) return;
    instance.setOption({ ...option, aria: { enabled: true, label: { description: label } },
      animation: !matchMedia('(prefers-reduced-motion: reduce)').matches, animationDuration: 260 }, true);
    if (!onSelect) return;
    const click = (point: { data?: unknown }) => {
      const data = point.data;
      if (data && typeof data === 'object' && 'key' in data && typeof data.key === 'string') {
        onSelect(data.key);
      }
    };
    instance.on('click', click);
    return () => { instance.off('click', click); };
  }, [label, option, onSelect]);
  return <div ref={host} className="chart" role="img" aria-label={label} />;
}

const axis = {
  axisLabel: { color: '#a7b8cf', fontFamily: 'IBM Plex Mono, monospace' },
  axisLine: { lineStyle: { color: '#30415c' } }, splitLine: { lineStyle: { color: '#22324a' } },
};
const tooltip = {
  renderMode: 'richText', backgroundColor: '#18283c', borderColor: '#52718a',
  textStyle: { color: '#eff6ff' }, confine: true,
};
const colors = ['#b0a4fa', '#59d8f5', '#69e3a2', '#f8c66a', '#ff8795', '#8a9ab0'];
const family = (status: number) => status >= 100 && status <= 599 ? Math.floor(status / 100) - 1 : 5;
const shortDate = (date: string) => date.slice(5);

export function rowKey(query: Query, row: DataRow): string {
  if (query === 'q1') return `${row.log_date}|${row.status_code}`;
  if (query === 'q3') return `${row.log_date}|${row.log_hour}`;
  return String(query === 'q2' ? row.rank_no : row.batch_id);
}

export function queryChart(query: Query, rows: DataRow[], bytes: boolean): EChartsCoreOption {
  const grid = { left: 64, right: 28, top: 30, bottom: 42 };
  if (query === 'q1') {
    const dates = Array.from(new Set(rows.map(row => String(row.log_date))));
    const series = ['1xx', '2xx', '3xx', '4xx', '5xx', 'Other'].map((name, group) => ({
      name, type: 'bar', stack: 'traffic', itemStyle: { color: colors[group] },
      data: dates.map(date => {
        const matching = rows.filter(row => row.log_date === date && family(Number(row.status_code)) === group);
        return { value: matching.reduce((n, row) => n + Number(row[bytes ? 'total_bytes' : 'request_count']), 0),
          key: matching[0] ? rowKey(query, matching[0]) : undefined };
      }),
    })).filter(series => series.data.some(point => point.value > 0));
    return { grid, tooltip: { ...tooltip, trigger: 'axis' },
      legend: { bottom: 0, textStyle: { color: '#a7b8cf' } },
      xAxis: { ...axis, type: 'category', data: dates, axisLabel: { ...axis.axisLabel, formatter: shortDate } },
      yAxis: { ...axis, type: 'value', name: bytes ? 'Bytes' : 'Requests', nameTextStyle: { color: '#a7b8cf' } },
      series };
  }
  if (query === 'q2') {
    const ranked = [...rows].reverse();
    return { grid: { left: 126, right: 28, top: 15, bottom: 28 }, tooltip: { ...tooltip, trigger: 'item',
      formatter: (p: {dataIndex: number}) => {
        const row = ranked[p.dataIndex];
        return `#${row.rank_no}  ${row.resource_path}\n${count(row.request_count)} requests · ${count(row.total_bytes)} bytes\n${count(row.distinct_host_count)} distinct hosts`;
      } },
      xAxis: { ...axis, type: 'value' },
      yAxis: { ...axis, type: 'category', data: ranked.map(r => `#${r.rank_no} ${r.resource_path}`),
        axisLabel: { ...axis.axisLabel, width: 115, overflow: 'truncate' } },
      series: [{ type: 'bar', itemStyle: { color: '#59d8f5', borderRadius: [0, 4, 4, 0] },
        data: ranked.map(row => ({ value: Number(row.request_count), key: rowKey(query, row) })) }] };
  }
  if (query === 'q3') {
    const dates = Array.from(new Set(rows.map(row => String(row.log_date))));
    const data = rows.map(row => ({ value: [Number(row.log_hour), dates.indexOf(String(row.log_date)),
      Number(row.error_rate) * 100], key: rowKey(query, row) }));
    return { grid: { left: 70, right: 26, top: 12, bottom: 51 },
      xAxis: { ...axis, type: 'category', data: Array.from({ length: 24 }, (_, h) => `${String(h).padStart(2, '0')}`) },
      yAxis: { ...axis, type: 'category', inverse: true, data: dates,
        axisLabel: { ...axis.axisLabel, formatter: shortDate } },
      visualMap: { type: 'piecewise', orient: 'horizontal', bottom: 0, left: 'center',
        pieces: [
          { value: 0, label: '0%', color: '#203957' },
          { gt: 0, lte: 0.25, label: '≤0.25%', color: '#286582' },
          { gt: 0.25, lte: 1, label: '≤1%', color: '#467ea6' },
          { gt: 1, lte: 5, label: '≤5%', color: '#9c8bf5' },
          { gt: 5, label: '>5%', color: '#ff8795' },
        ], textStyle: { color: '#a7b8cf' } },
      tooltip: { ...tooltip, formatter: (p: { dataIndex: number }) => {
        const row = rows[p.dataIndex];
        return `${row.log_date}  ${String(row.log_hour).padStart(2, '0')}:00\n${count(Number(row.error_rate) * 100, 3)}% errors · ${count(row.error_request_count)} of ${count(row.total_request_count)} requests`;
      } },
      series: [{ type: 'heatmap', data, itemStyle: { borderColor: '#102034', borderWidth: 1 } }] };
  }
  return { grid, tooltip: { ...tooltip, trigger: 'axis' },
    xAxis: { ...axis, type: 'category', data: rows.map(row => String(row.batch_id)) }, yAxis: { ...axis, type: 'value' },
    legend: { bottom: 0, textStyle: { color: '#a7b8cf' } },
    series: [
      { name: 'Records', type: 'bar', itemStyle: { color: '#59d8f5' },
        data: rows.map((row, index) => ({ value: Number(row.record_count), key: rowKey(query, row),
          itemStyle: { color: index === rows.length - 1 ? '#ba9cff' : '#59d8f5' } })) },
      { name: 'Malformed', type: 'bar', itemStyle: { color: '#ff8795' }, barMinHeight: 0,
        data: rows.map(row => ({ value: Number(row.malformed_count), key: rowKey(query, row) })) },
    ] };
}

export function compareChart(runs: Run[], breakdown: boolean): EChartsCoreOption {
  const series = breakdown ? stages.map(stage => ({ name: stage.label, type: 'bar', stack: 'stages',
    itemStyle: { color: stage.color }, data: runs.map(run => run.stages?.find(metric => metric.stage_name === stage.key)?.runtime_seconds ?? null) }))
    : [{ type: 'bar', name: 'Runtime', barMaxWidth: 44, data: runs.map(run => ({ value: run.runtime_seconds,
      itemStyle: { color: method(run.pipeline_name).color, borderRadius: [5, 5, 0, 0] } })) }];
  return { grid: { left: 57, right: 25, top: 26, bottom: breakdown ? 65 : 38 },
    tooltip: { ...tooltip, trigger: 'axis', valueFormatter: (value: number) => seconds(value) },
    legend: breakdown ? { bottom: 0, textStyle: { color: '#a7b8cf' } } : undefined,
    xAxis: { ...axis, type: 'category', data: runs.map(run => method(run.pipeline_name).label) },
    yAxis: { ...axis, type: 'value', min: 0, name: 'Seconds', nameTextStyle: { color: '#a7b8cf' } }, series };
}
