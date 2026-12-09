import {request} from './api.js';
import {byId, info, table} from './display.js';

export function bindReader() {
  const form = byId('scan-form');
  const pinButton = byId('pin');
  const next = byId('next');
  let view = null;
  let cursor = null;
  let query = null;
  let revision = 0;

  function renderView() {
    pinButton.textContent = view ? '释放固定视图' : '固定当前视图';
    info('view-state', view ? `固定序号 ${view.sequence} · 清单代次 ${view.generation}` : '读取最新提交');
  }

  async function scan(after = null) {
    const ticket = ++revision;
    if (after === null) {
      query = new URLSearchParams();
      for (const [name, value] of new FormData(form)) {
        if (value) query.set(name, value);
      }
    }
    const params = new URLSearchParams(query);
    if (after !== null) params.set('after', after);
    if (view) params.set('view', view.view);
    next.disabled = true;
    info('scan-message');
    try {
      const result = await request(`/api/scan?${params}`);
      if (ticket !== revision) return;
      table('scan-rows', result.rows.map(row => [row.key, row.value, row.sequence]), 3, '该区间暂无可见记录');
      cursor = result.next_after;
      next.disabled = !view || !cursor;
      const budget = params.get('budget');
      const note = budget ? ` · 预算 ${budget} B` : '';
      info('scan-summary', `序号 ${result.sequence} · ${result.rows.length} 条${note}${cursor && !view ? ' · 固定视图后可续页' : ''}`);
    } catch (error) {
      if (ticket !== revision) return;
      if (error.status === 410) {
        view = null;
        renderView();
      }
      if (error.code === 'budget-exceeded') {
        const at = error.after ? `边界 ${error.after}` : `键 ${error.key}`;
        info('scan-message', `${error.message}：${at} 需 ${error.required_bytes} B，请提高预算后从同一位置重试`, true);
        return;
      }
      info('scan-message', error.message, true);
    }
  }

  form.addEventListener('submit', event => {
    event.preventDefault();
    void scan();
  });
  form.addEventListener('input', () => { next.disabled = true; });
  next.addEventListener('click', () => { if (cursor) void scan(cursor); });
  pinButton.addEventListener('click', async () => {
    pinButton.disabled = true;
    try {
      if (view) {
        await request(`/api/views/${view.view}`, 'DELETE');
        view = null;
      } else {
        view = await request('/api/views', 'POST', {});
      }
      renderView();
      await scan();
    } catch (error) {
      if (error.status === 410) {
        view = null;
        renderView();
        next.disabled = true;
      }
      info('scan-message', error.message, true);
    } finally {
      pinButton.disabled = false;
    }
  });
  return () => { if (!view) return scan(); };
}
