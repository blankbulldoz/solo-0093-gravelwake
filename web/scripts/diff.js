import {request} from './api.js';
import {byId, info} from './display.js';

const KIND_TEXT = {added: '新增', deleted: '删除', revised: '修订'};
const MAX_LIMIT = 200;

const state = {
  signature: '',
  left: '',
  right: '',
  after: null,
  page: 0,
  shown: 0,
  revision: 0,
  loading: false,
};

function viewOptionLabel(view) {
  return `序号 ${view.sequence} · 代次 ${view.generation} · ${view.view.slice(0, 8)}… · 剩余 ${Math.max(0, Math.round(view.expires_in))}s`;
}

function fillSelect(select, views, selected) {
  const placeholder = select.options[0];
  select.replaceChildren(placeholder);
  for (const view of views) {
    const option = document.createElement('option');
    option.value = view.view;
    option.textContent = viewOptionLabel(view);
    select.append(option);
  }
  select.value = selected && views.some(view => view.view === selected) ? selected : '';
  return select.value;
}

// Called from the shared volume refresh so the two pickers always list the
// currently active fixed views (tokens, read-point sequences and lease).
export function renderDiffViews(status) {
  const views = Array.isArray(status.views) ? status.views : [];
  const signature = views.map(v => `${v.view}:${v.sequence}:${v.generation}`).join('|');
  if (signature !== state.signature) {
    state.signature = signature;
    state.left = fillSelect(byId('diff-left'), views, state.left);
    state.right = fillSelect(byId('diff-right'), views, state.right);
    byId('diff-swap').disabled = !state.left || !state.right;
  }
}

function kindBadge(kind) {
  const badge = document.createElement('span');
  badge.className = `diff-badge diff-badge-${kind}`;
  badge.textContent = KIND_TEXT[kind] ?? kind;
  return badge;
}

function sideCell(record, side) {
  const cell = document.createElement('td');
  cell.className = `diff-side diff-side-${side}`;
  if (!record) {
    const missing = document.createElement('span');
    missing.className = 'diff-absent';
    missing.textContent = side === 'left' ? '— 左侧无此键 —' : '— 右侧无此键 —';
    cell.append(missing);
    return cell;
  }
  const revision = document.createElement('div');
  revision.className = 'diff-revision';
  revision.textContent = `修订 #${record.sequence}`;
  const value = document.createElement('pre');
  value.className = 'diff-value';
  value.textContent = record.value ?? '';
  cell.append(revision, value);
  return cell;
}

function renderPage(rows) {
  const body = byId('diff-rows');
  body.replaceChildren();
  if (rows.length === 0) {
    const row = document.createElement('tr');
    const cell = document.createElement('td');
    cell.colSpan = 4;
    cell.className = 'empty';
    cell.textContent = state.page === 0 ? '两个视图之间没有差异' : '本页没有差异';
    row.append(cell);
    body.append(row);
    return;
  }
  for (const item of rows) {
    const row = document.createElement('tr');
    row.className = `diff-row diff-row-${item.kind}`;
    const keyCell = document.createElement('td');
    keyCell.className = 'diff-key';
    keyCell.textContent = item.key;
    const kindCell = document.createElement('td');
    kindCell.className = 'diff-kind-cell';
    kindCell.append(kindBadge(item.kind));
    row.append(keyCell, kindCell, sideCell(item.left, 'left'), sideCell(item.right, 'right'));
    body.append(row);
  }
}

function summaryLine(data) {
  const counts = data.counts ?? data.total;
  const head = counts
    ? `完整差异共 ${counts.all} 处：新增 ${counts.added} · 删除 ${counts.deleted} · 修订 ${counts.revised}`
    : '差异核对中';
  return `${head}　｜　第 ${state.page} 页本批 ${data.rows.length} 条 · 已逐页列出 ${state.shown} 条`;
}

function pageInfo(data) {
  const position = state.after
    ? `续页边界 ${state.after}`
    : (data.next_after ? `下一页边界 ${data.next_after}` : '已到最后一页');
  return `第 ${state.page} 页 · 左侧读点序号 ${data.left_sequence} / 右侧读点序号 ${data.right_sequence} · ${position}`;
}

function resetPaging() {
  state.after = null;
  state.page = 0;
  state.shown = 0;
  byId('diff-next').disabled = true;
  byId('diff-restart').disabled = true;
  byId('diff-page-info').textContent = '—';
  byId('diff-summary').textContent = '选择两个固定视图后开始核对';
  byId('diff-rows').innerHTML =
    '<tr><td colspan="4" class="empty">尚未开始差异核对</td></tr>';
}

async function fetchPage({restart = false} = {}) {
  if (state.loading) return;
  const leftSelect = byId('diff-left');
  const rightSelect = byId('diff-right');
  const limit = Number(byId('diff-limit').value);
  const left = leftSelect.value;
  const right = rightSelect.value;
  if (!left || !right) {
    info('diff-message', '请先在两侧各选择一个固定视图');
    return;
  }
  if (left === right) {
    info('diff-message', '左右两侧须是两个不同的固定视图');
    return;
  }
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
    info('diff-message', `页条数须为 1–${MAX_LIMIT} 的整数`);
    return;
  }
  if (restart) {
    state.after = null;
    state.page = 0;
    state.shown = 0;
  }
  state.left = left;
  state.right = right;
  const ticket = ++state.revision;
  state.loading = true;
  byId('diff-next').disabled = true;
  byId('diff-restart').disabled = true;
  info('diff-message');
  try {
    const params = new URLSearchParams({left, right, limit: String(limit)});
    if (state.after) params.set('after', state.after);
    const data = await request(`/api/diff?${params.toString()}`);
    if (ticket !== state.revision) return;
    state.page += 1;
    state.shown += data.rows.length;
    renderPage(data.rows);
    state.after = data.next_after;
    byId('diff-summary').textContent = summaryLine(data);
    byId('diff-page-info').textContent = pageInfo(data);
    byId('diff-next').disabled = !data.next_after;
    byId('diff-restart').disabled = false;
    byId('diff-swap').disabled = false;
  } catch (error) {
    if (ticket !== state.revision) return;
    byId('diff-restart').disabled = state.page === 0;
    if (error.status === 410 && error.side) {
      const sideName = error.side === 'left' ? '左侧' : '右侧';
      const token = error.payload?.view ? `（标识 ${String(error.payload.view).slice(0, 8)}…）` : '';
      info('diff-message',
        `${sideName}视图已失效${token}：已被释放、到期或服务重启后标识失效。` +
        `原位置游标 ${state.after ?? '开头'} 仍保留；请重新选择有效的${sideName}视图，` +
        '然后回到开头核对，或在同一对读点恢复后从该位置续页。', true);
    } else {
      info('diff-message', error.message, true);
    }
    byId('diff-next').disabled = true;
  } finally {
    state.loading = false;
  }
}

export function bindDiff() {
  async function pinCurrent(side) {
    const button = byId(side === 'left' ? 'diff-pin-left' : 'diff-pin-right');
    const selectId = side === 'left' ? 'diff-left' : 'diff-right';
    button.disabled = true;
    try {
      const pin = await request('/api/views', 'POST', {});
      const status = await request('/api/volume');
      renderDiffViews(status);
      state[side] = pin.view;
      byId(selectId).value = pin.view;
      byId('diff-swap').disabled = !(byId('diff-left').value && byId('diff-right').value);
      resetPaging();
      info('diff-message', `已把当前最新读点固定为${side === 'left' ? '左' : '右'}侧（序号 ${pin.sequence}），可选择另一侧后开始核对`);
    } catch (error) {
      info('diff-message', error.message, true);
    } finally {
      button.disabled = false;
    }
  }

  byId('diff-form').addEventListener('submit', event => {
    event.preventDefault();
    void fetchPage({restart: true});
  });
  byId('diff-next').addEventListener('click', () => { void fetchPage(); });
  byId('diff-restart').addEventListener('click', () => { void fetchPage({restart: true}); });
  byId('diff-pin-left').addEventListener('click', () => { void pinCurrent('left'); });
  byId('diff-pin-right').addEventListener('click', () => { void pinCurrent('right'); });
  byId('diff-swap').addEventListener('click', () => {
    const leftSelect = byId('diff-left');
    const rightSelect = byId('diff-right');
    const swapped = leftSelect.value;
    leftSelect.value = rightSelect.value;
    rightSelect.value = swapped;
    resetPaging();
    void fetchPage({restart: true});
  });
  for (const id of ['diff-left', 'diff-right']) {
    byId(id).addEventListener('change', () => {
      state.left = byId('diff-left').value;
      state.right = byId('diff-right').value;
      byId('diff-swap').disabled = !state.left || !state.right;
      resetPaging();
    });
  }
  byId('diff-refresh-views').addEventListener('click', () => {
    byId('refresh').click();
  });
}
