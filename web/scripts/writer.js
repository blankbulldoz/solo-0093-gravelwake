import {request} from './api.js';
import {byId, info} from './display.js';

export function bindWriter(refresh) {
  byId('commit').addEventListener('click', async event => {
    const button = event.currentTarget;
    button.disabled = true;
    try {
      let changes;
      try {
        changes = JSON.parse(byId('changes').value);
      } catch {
        throw new Error('请检查操作 JSON');
      }
      const ack = await request('/api/commit', 'POST', {changes});
      info('commit-state', `提交 ${ack.sequence} 已耐久 · ${ack.count} 条操作`);
      await refresh();
    } catch (error) {
      info('commit-state', error.message, true);
    } finally {
      button.disabled = false;
    }
  });

  byId('erase-form').addEventListener('submit', async event => {
    event.preventDefault();
    const button = byId('erase');
    button.disabled = true;
    try {
      const fields = new FormData(event.currentTarget);
      const lower = fields.get('lower');
      const upper = fields.get('upper');
      const ack = await request('/api/erase', 'POST', {lower, upper});
      info('erase-state', `清理 ${ack.sequence} 已耐久 · 实际清掉 ${ack.removed} 个可见键`);
      await refresh();
    } catch (error) {
      info('erase-state', error.message, true);
    } finally {
      button.disabled = false;
    }
  });
}
