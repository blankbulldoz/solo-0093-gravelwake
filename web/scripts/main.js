import {request} from './api.js';
import {byId, info} from './display.js';
import {bindMaintenance, renderVolume} from './maintenance.js';
import {bindReader} from './reader.js';
import {bindWriter} from './writer.js';
import {bindRehearsal} from './rehearsal.js';

let statusRevision = 0;
async function refresh() {
  const ticket = ++statusRevision;
  try {
    const data = await request('/api/volume');
    if (ticket === statusRevision) renderVolume(data);
  } catch (error) {
    if (ticket === statusRevision) {
      info('link-state', error.message, true);
      for (const id of ['flush', 'compact']) byId(id).disabled = false;
    }
  }
}

const readLatest = bindReader();
bindMaintenance(refresh);
bindWriter(() => Promise.all([refresh(), readLatest()]));
bindRehearsal();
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

