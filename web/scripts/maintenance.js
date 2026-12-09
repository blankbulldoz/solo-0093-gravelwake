import {request} from './api.js';
import {byId, bytes, info, table} from './display.js';

const names = {flush: '落盘', compact: '全量归并',
  'compact-start': '开启分轮归并', 'compact-step': '推进归并轮次'};
const singleButtons = ['flush', 'compact', 'compact-start', 'compact-step'];

function short(name) {
  return name ? name.replace(/^run-/, '').replace(/\.gws$/, '').slice(0, 12) : '—';
}

export function renderVolume(state) {
  const metrics = {head: state.head, covered: state.covered, generation: state.generation,
    'active-count': state.active_count, 'wal-bytes': bytes(state.wal_bytes)};
  for (const [id, value] of Object.entries(metrics)) info(id, value);
  info('link-state', '卷已打开');
  table('run-rows', state.runs.map(run => [run.name, `${run.first} — ${run.last}`, run.count,
    run.tombstones, bytes(run.bytes)]), 5, '尚无不可变段');
  const report = state.recovery;
  info('mounted', `本次打开：装载耗时 ${report.mount_ms} 毫秒 · 重放 ${report.frames} 帧 · `
    + `清理尾部 ${bytes(report.tail_bytes)} · 回收 ${report.orphan_files} 个遗留文件`);
  renderPlan(state.compaction);
  const job = state.job;
  let summary = '暂无维护作业';
  if (job) {
    const name = names[job.kind] ?? job.kind;
    if (job.state === 'running') summary = `${name}进行中`;
    if (job.state === 'failed') summary = `${name}失败：${job.message}`;
    if (job.state === 'complete') summary = `${name}完成 · ${summarizeResult(job)} · ${job.elapsed_ms} 毫秒`;
  }
  info('job-state', summary, job?.state === 'failed');
  for (const id of singleButtons) byId(id).disabled = job?.state === 'running';
}

function summarizeResult(job) {
  const result = job.result ?? {};
  if (job.kind === 'flush') return `${result.written} 条落盘`;
  if (job.kind === 'compact') return `${result.input_runs} 段合为 ${result.output_runs} 段`;
  if (job.kind === 'compact-start') return `每轮 ${result.limit} 段，待处理 ${result.pending} 个`;
  if (job.kind === 'compact-step') {
    const m = result.metrics ?? {};
    return `第 ${result.round} 轮纳入 ${result.processed?.length ?? 0} 段`
      + `，重用中间段 ${m.reused_records ?? 0} 条 / ${bytes(m.reused_bytes ?? 0)}`
      + `，新纳入 ${m.original_records ?? 0} 条 / ${bytes(m.original_bytes ?? 0)}`
      + (result.final_round ? '，计划收尾' : '');
  }
  return '完成';
}

function renderPlan(plan) {
  if (!plan) {
    info('plan-state', '尚无分轮归并计划（开启后每个维护窗口推进一轮，进度随清单持久）');
    table('round-rows', [], 5, '尚无已确认轮次');
    return;
  }
  info('plan-state', `已确认 ${plan.rounds} 轮 · 已处理原始段 ${plan.processed_count} 个`
    + ` · 待处理 ${plan.pending_count} 个 · 每轮最多 ${plan.limit} 个`
    + (plan.intermediate ? ` · 当前中间段 ${plan.intermediate}` : ''));
  table('round-rows', plan.history.map(item => [
    `第 ${item.round} 轮`,
    item.processed.map(short).join(', '),
    short(item.reused),
    short(item.output),
    item.drop_tombstones ? '是（收尾）' : '否',
  ]), 5, '尚无已确认轮次');
}

function parseRuns() {
  const raw = byId('compact-runs').value.trim();
  if (!raw) return {};
  const runs = JSON.parse(raw);
  if (!Array.isArray(runs) || runs.some(name => typeof name !== 'string')) {
    throw new Error('本轮段名须为 JSON 字符串数组');
  }
  return {runs};
}

export function bindMaintenance(refresh) {
  byId('flush').addEventListener('click', () => maintain('flush', refresh));
  byId('compact').addEventListener('click', () => maintain('compact', refresh));
  byId('compact-start').addEventListener('click', () => maintain('compact-start', refresh));
  byId('compact-step').addEventListener('click', () => {
    let extra = {};
    try {
      extra = parseRuns();
    } catch (error) {
      info('job-state', error.message, true);
      return;
    }
    maintain('compact-step', refresh, extra);
  });
}

async function maintain(kind, refresh, extra) {
  for (const id of singleButtons) byId(id).disabled = true;
  try {
    await request('/api/maintenance', 'POST', {kind, ...extra});
    await refresh();
  } catch (error) {
    await refresh();
    info('job-state', error.message, true);
  }
}
