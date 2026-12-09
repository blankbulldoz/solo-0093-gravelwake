import {request} from './api.js';
import {byId, info, table} from './display.js';

const labels = {'wal-order': 'WAL 序号不连续', 'run-invalid': '段校验失败'};
const failures = {window: '未命中声明的窗口', lost: '丢失已确认数据', diverged: '二次打开不收敛',
  harness: '验证环境异常'};

function describe(opening) {
  if (opening.state === 'opened') {
    const tail = opening.recovery.tail_bytes;
    return tail ? `已打开 · 截去尾部 ${tail} B` : '已打开';
  }
  return labels[opening.code] ?? opening.message;
}

function renderMatrix(data) {
  const rows = data.rows.map(row => row.failure
    ? [row.case, failures[row.failure] ?? row.failure, row.detail, `${row.elapsed_ms} 毫秒`]
    : [row.case, `命中窗口 · 序号 ${row.sequence}`, `${row.references.length} 个引用文件 · 首次遗留 ${row.orphan_first} / 二次 ${row.orphan_second}`, `${row.elapsed_ms} 毫秒`]);
  table('rehearsal-rows', rows, 4, '无观测');
  info('rehearsal-json', JSON.stringify(data, null, 2));
  const verdict = data.passed ? '六例窗口命中且两次重开一致' :
    `失败：${data.failures.map(name => failures[name] ?? name).join('、')}`;
  info('rehearsal-state', `合计 ${data.elapsed_ms} / ${data.budget_ms} 毫秒 · ${verdict}`);
}

export function bindRehearsal() {
  const form = byId('rehearsal-form');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = form.querySelector('button');
    button.disabled = true;
    byId('rehearsal-result').hidden = true;
    const caseName = new FormData(form).get('case');
    info('rehearsal-state', caseName === 'publication-windows'
      ? '正在依次中断六个发布窗口并重开核对' : '正在准备隔离卷并重开两次');
    try {
      const data = await request('/api/rehearsal', 'POST', {case: caseName});
      if (caseName === 'publication-windows') {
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
