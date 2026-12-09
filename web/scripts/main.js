import {request} from './api.js';
import {byId, info} from './display.js';
import {bindDiff, renderDiffViews} from './diff.js';
import {bindMaintenance, renderVolume} from './maintenance.js';
import {bindReader} from './reader.js';
import {bindRehearsal} from './rehearsal.js';

let statusRevision = 0;
async function refresh() {
  const ticket = ++statusRevision;
  try {
    const data = await request('/api/volume');
    if (ticket === statusRevision) {
      renderVolume(data);
      renderDiffViews(data);
    }
  } catch (error) {
    if (ticket === statusRevision) {
      info('link-state', error.message, true);
      for (const id of ['flush', 'compact']) byId(id).disabled = false;
    }
  }
}

const readLatest = bindReader();
bindMaintenance(refresh);
bindRehearsal();
bindDiff();
byId('refresh').addEventListener('click', () => { void refresh(); void readLatest(); });
setInterval(refresh, 1800);
void refresh();
void readLatest();

for (const [id, field] of [['sample-base', 'first'], ['sample-change', 'second']]) {
  byId(id).addEventListener('click', async () => {
    try {
      const sample = await request('/api/sample');
      byId('changes').value = JSON.stringify(sample[field], null, 2);
      info('commit-state');
    } catch (error) {
      info('commit-state', error.message, true);
    }
  });
}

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
    await Promise.all([refresh(), readLatest()]);
  } catch (error) {
    info('commit-state', error.message, true);
  } finally {
    button.disabled = false;
  }
});
