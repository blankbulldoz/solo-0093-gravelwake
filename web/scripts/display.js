export const byId = id => document.getElementById(id);

export function info(id, text = '', error = false) {
  const node = byId(id);
  node.textContent = text;
  node.classList.toggle('error', error);
}

export function table(id, rows, width, empty) {
  const body = byId(id);
  if (rows.length === 0) {
    const cell = document.createElement('td');
    cell.colSpan = width;
    cell.className = 'empty';
    cell.textContent = empty;
    const row = document.createElement('tr');
    row.append(cell);
    body.replaceChildren(row);
    return;
  }
  body.replaceChildren(...rows.map(values => {
    const row = document.createElement('tr');
    for (const value of values) {
      const cell = document.createElement('td');
      cell.textContent = value;
      row.append(cell);
    }
    return row;
  }));
}

export function bytes(size) {
  return size < 1024 ? `${size} B` : `${(size / 1024).toFixed(1)} KiB`;
}
