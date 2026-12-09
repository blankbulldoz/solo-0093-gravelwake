import {request} from './api.js';
import {byId, info} from './display.js';

export function bindSwap(refresh, readLatest) {
  const form = byId('swap-form');
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = form.querySelector('button');
    button.disabled = true;
    const fields = new FormData(form);
    try {
      const ack = await request('/api/swap', 'POST',
        {left: fields.get('left'), right: fields.get('right')});
      info('swap-state',
        `交换确认序号 ${ack.sequence} · ${ack.count} 条修订（${ack.tombstones} 条墓碑）· 代次 ${ack.generation}`,
        false);
      await Promise.all([refresh(), readLatest()]);
    } catch (error) {
      info('swap-state', error.message, true);
    } finally {
      button.disabled = false;
    }
  });
}
