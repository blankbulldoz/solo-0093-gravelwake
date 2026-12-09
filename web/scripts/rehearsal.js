import {request} from './api.js';
import {byId, info, table} from './display.js';

const labels = {'wal-order': 'WAL 序号不连续', 'run-invalid': '段校验失败'};

const PATH_ORDER = ['acked', 'durable-unacked', 'partial-record'];
const VERDICT_TEXT = {
  'target-receipted-effective': '已收回执且完整生效',
  'target-unacked-effective': '回执未达但完整生效',
  'target-not-persisted': '未完整持久、未生效',
  'insufficient-evidence': '证据不足',
  'seed-confirmed': '种子批已印证',
  'cover-confirmed': '覆盖批已确认',
};

function describe(opening) {
  if (opening.state === 'opened') {
    const tail = opening.recovery.tail_bytes;
    return tail ? `已打开 · 截去尾部 ${tail} B` : '已打开';
  }
  return labels[opening.code] ?? opening.message;
}

function text(value, missing = '—') {
  if (value === null || value === undefined) return missing;
  return String(value);
}

function keyState(pathReport, key) {
  const value = pathReport.first_read.values[key];
  return value === null || value === undefined ? '缺席（墓碑）' : value;
}

export function renderMatrix(data) {
  byId('rehearsal-generic').hidden = true;
  byId('rehearsal-json-details').hidden = true;
  byId('matrix-result').hidden = false;

  const work = data.working_volume || {};
  byId('matrix-headline').textContent =
    `演练窗口 ${data.timing.elapsed_ms} ms（上限 ${data.timing.budget_ms} ms，` +
    `${data.timing.within_budget ? '达标' : '超时'}）· 短写 ${data.batch_budget.written}/${data.batch_budget.limit} 批` +
    ` · 正常工作卷 ${work.external_id ?? 'R007-WORK'} 回执 sequence=${work.receipt?.sequence ?? '—'}` +
    `（${work.during_path ?? '—'} 待中断阶段）· 总判定：${data.ok ? '全部通过' : '存在未通过项'}`;

  const summaryByPath = Object.fromEntries(data.summary.map(item => [item.path, item]));
  const pathRows = PATH_ORDER.map(pid => {
    const path = data.paths[pid];
    const summary = summaryByPath[pid] || {};
    const target = path.batches.find(batch => batch.external_id === 'R007-TARGET') || {};
    const firstValues = path.first_read.values;
    const firstState = `a=${keyState(path, data.plan.keys.update_a)}；` +
      `b=${keyState(path, data.plan.keys.update_b)}；c=${keyState(path, data.plan.keys.delete_c)}`;
    const evidence = (target.evidence_refs || []).slice(0, 2).join('；');
    return [
      path.title,
      path.cut,
      summary.receipt === 'received' ? '已收到' : '未收到',
      target.persisted_complete ? `完整帧 seq=${text(target.wal_sequence)}` : '无完整帧（撕裂尾）',
      firstState,
      `${VERDICT_TEXT[target.verdict] ?? target.verdict}｜${evidence}`,
    ];
  });
  table('matrix-path-rows', pathRows, 6, '无三路径结果');

  const keys = data.convergence.compared_keys;
  const keyRows = keys.map(key => [
    key,
    keyState(data.paths.acked, key),
    keyState(data.paths['durable-unacked'], key),
    keyState(data.paths['partial-record'], key),
    text(data.convergence.second_open_values.acked[key]),
  ]);
  table('matrix-key-rows', keyRows, 5, '无键值对账');

  const numberRows = data.numbering.rows.map(row => [
    row.path,
    row.external_id,
    row.role,
    row.wal_sequence === null || row.wal_sequence === undefined
      ? (row.claimed_sequence ? `自称 ${row.claimed_sequence}/未承认` : '—')
      : String(row.wal_sequence),
    row.receipt_received ? '有' : '无',
    VERDICT_TEXT[row.verdict] ?? row.verdict,
  ]);
  table('matrix-number-rows', numberRows, 6, '无编号记录');

  const ablation = data.ablation || {};
  byId('matrix-ablation').textContent =
    `证据抽除对照：删除 ${ablation.removed_evidence ?? '—'}（${ablation.removed_bytes ?? '?'} B，` +
    `复制卷重解析 ${ablation.rerun_wal_frames ?? '?'} 帧）→ 受影响批次 R007-TARGET 裁定为 ` +
    `${VERDICT_TEXT[ablation.target?.verdict] ?? ablation.target?.verdict ?? '—'}` +
    `（${(ablation.target?.reasons || []).join('；') || '无原因'}）；` +
    `其余批次 ${JSON.stringify(ablation.other_batches || {})}；对照${ablation.passed ? '通过 ✓' : '未通过 ✗'}`;

  const checkRows = data.checks.map(check => [
    check.name,
    check.ok ? '✓ 通过' : '✗ 未通过',
    check.detail,
  ]);
  table('matrix-check-rows', checkRows, 3, '无自检结果');

  byId('matrix-json').textContent = JSON.stringify(data, null, 2);
  info('rehearsal-state',
    `${data.ok ? '三路径回执对照全部通过' : '三路径对照存在未通过项'} · 演练窗口 ${data.timing.elapsed_ms} ms`);
}

export function bindRehearsal() {
  const form = byId('rehearsal-form');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = form.querySelector('button');
    button.disabled = true;
    const caseName = new FormData(form).get('case');
    byId('rehearsal-result').hidden = true;
    byId('matrix-result').hidden = true;
    byId('rehearsal-generic').hidden = false;
    byId('rehearsal-json-details').hidden = false;
    info('rehearsal-state', caseName === 'receipt-matrix'
      ? '正在准备三条隔离对照卷，并在三个回执/持久化窗口实际终止子进程'
      : '正在准备隔离卷并重开两次');
    try {
      const data = await request('/api/rehearsal', 'POST', {case: caseName});
      if (data.drill === 'r007-receipt-matrix') {
        renderMatrix(data);
        byId('rehearsal-result').hidden = false;
        return;
      }
      const before = data.before;
      const rows = [['中断前 · 最新', `${before.current.rows.length} 条可见`, before.current.sequence, '—'],
        ['中断前 · 固定', `${before.historical.rows.length} 条可见`, before.historical.sequence, '—']];
      for (const [name, result] of [['首次重开', data.first], ['再次重开', data.second]]) {
        rows.push([name, describe(result), result.scan?.sequence ?? '—', `${result.elapsed_ms} 毫秒`]);
      }
      table('rehearsal-rows', rows, 4, '无观测');
      info('rehearsal-json', JSON.stringify(data, null, 2));
      const verdict = data.same_view ? '两次结果与中断前一致' : data.same_class ? '两次拒绝分类一致' : '两次结论有差异';
      info('rehearsal-state', `${data.exit_code === 0 ? '正常退出' : '进程已终止'} · ${verdict}`);
      byId('rehearsal-result').hidden = false;
    } catch (error) {
      info('rehearsal-state', error.message, true);
    } finally {
      button.disabled = false;
    }
  });
}
