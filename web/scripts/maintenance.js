import {request} from './api.js';
import {byId, bytes, info, table} from './display.js';

const names = {flush: '落盘', compact: '归并'};

export function renderVolume(state) {
  const metrics = {head: state.head, covered: state.covered, generation: state.generation,
    'active-count': state.active_count, 'wal-bytes': bytes(state.wal_bytes),
    'erase-count': state.erasures ?? 0};
  for (const [id, value] of Object.entries(metrics)) info(id, value);
  info('link-state', '卷已打开');
  table('run-rows', state.runs.map(run => [run.name, `${run.first} — ${run.last}`, run.count,
    run.tombstones, bytes(run.bytes)]), 5, '尚无不可变段');
  const report = state.recovery;
  info('mounted', `本次打开：重放 ${report.frames} 帧 · 清理尾部 ${bytes(report.tail_bytes)} · 回收 ${report.orphan_files} 个遗留文件`);
  const job = state.job;
  let summary = '暂无维护作业';
  if (job) {
    const name = names[job.kind];
    if (job.state === 'running') summary = `${name}进行中`;
    if (job.state === 'failed') summary = `${name}失败：${job.message}`;
    if (job.state === 'complete') {
      const result = job.kind === 'flush' ? `${job.result.written} 条落盘` :
        `${job.result.input_runs} 段合为 ${job.result.output_runs} 段`;
      summary = `${name}完成 · ${result} · ${job.elapsed_ms} 毫秒`;
    }
  }
  info('job-state', summary, job?.state === 'failed');
  for (const kind of Object.keys(names)) byId(kind).disabled = job?.state === 'running';
}

export function bindMaintenance(refresh) {
  for (const kind of Object.keys(names)) {
    byId(kind).addEventListener('click', async () => {
      byId('flush').disabled = true;
      byId('compact').disabled = true;
      try {
        await request('/api/maintenance', 'POST', {kind});
        await refresh();
      } catch (error) {
        await refresh();
        info('job-state', error.message, true);
      }
    });
  }
}
