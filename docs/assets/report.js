// Every plot uses the measurements in the HTML tables, also available without JS.
/** @param {string} id */
function byId(id) {
  const node = document.getElementById(id);
  if (!node) throw new Error(`Missing element: ${id}`);
  return node;
}
/** @param {string} id */
function tableById(id) {
  const node = byId(id);
  if (!(node instanceof HTMLTableElement)) throw new Error(`Expected table: ${id}`);
  return node;
}
/** @param {string} id */
function rowById(id) {
  const row = byId(id);
  if (!(row instanceof HTMLTableRowElement)) throw new Error(`Expected row: ${id}`);
  return row;
}
/** @param {HTMLTableRowElement} row @param {number} col */
const ms = (row, col) => Number(row.cells[col].textContent);
/** @param {HTMLTableRowElement} row */
const label = (row) => row.cells[0].textContent;
/** @param {string} tag @param {string} className @param {string} [text] */
function element(tag, className, text) {
  const el = document.createElement(tag);
  el.className = className;
  if (text !== undefined) el.textContent = text;
  return el;
}

/** @param {number} value @param {number} max */
function track(value, max) {
  const track = element('span', 'track');
  const fill = element('i', '');
  fill.style.width = `${(100 * value) / max}%`;
  track.append(fill);
  return track;
}

/** @param {HTMLElement} chart @param {Iterable<HTMLTableRowElement>} rows
 * @param {number} col @param {number} max @param {boolean} [compact] */
function drawBars(chart, rows, col, max, compact = false) {
  for (const row of rows) {
    const bar = element('div', `bar ${row.className}`);
    const name = compact ? label(row).split(',')[0] : label(row);
    bar.append(
      element('span', '', name),
      track(ms(row, col), max),
      element('span', 'value', row.cells[col].textContent),
    );
    chart.append(bar);
  }
}

const launch = Array.from(tableById('times').tBodies[0].rows).sort((a, b) => ms(a, 1) - ms(b, 1));
drawBars(byId('launch'), launch, 1, Math.max(...launch.map((row) => ms(row, 1))));
const saved = 100 * (1 - ms(rowById('batch'), 1) / ms(rowById('group'), 1));
byId('saving').append(
  element('code', '', 'go.batch'), ` took ${Math.round(saved)}% less time than `,
  element('code', '', 'go.WaitGroup'), '. ',
);

// Keep scales fixed as readers toggle launch methods and loop layouts.
/** @type {[number, string][]} */
const workloads = [
  [6, 'All 32 CPU jobs went to one loop.'],
  [5, '32 jobs split evenly, with 2 ms pauses.'],
  [4, '32 jobs summed 60,000 squares each.'],
  [1, 'Each task yielded once.'],
  [2, '4,096 tasks slept for 2 ms each.'],
  [3, '128 local socket pairs, 32 round trips each.'],
];
let useGroup = false;
let processes = false;
function compare() {
  const table = tableById('times');
  const rows = [useGroup ? 'group' : 'batch', 'stock', ...(processes ? ['ap', 'up'] : ['at', 'ut'])].map(
    rowById,
  );
  const charts = byId('charts');
  charts.replaceChildren();
  for (const [col, subtitle] of workloads) {
    const chart = element('figure', 'chart');
    chart.append(
      element('h3', '', table.rows[0].cells[col].textContent),
      element('figcaption', '', subtitle),
    );
    const max = Math.max(...Array.from(table.tBodies[0].rows, (row) => ms(row, col)));
    const bars = document.createElement('div');
    drawBars(bars, rows, col, max, true);
    chart.append(bars);
    charts.append(chart);
  }
  const layout = processes ? 'processes' : 'threads';
  byId('context').textContent =
    `asyncio and uvloop ran on four ${layout}. TonIO always used four threads. ` +
    (useGroup
      ? 'WaitGroup tracks each child. Stock TonIO starts the batch in one call.'
      : 'Both batch calls use the same TonIO API. Small differences varied across runs.');
}

/** @param {string} id @param {(index: number) => void} select */
function choices(id, select) {
  const buttons = byId(id).querySelectorAll('button');
  buttons.forEach((button, index) =>
    button.addEventListener('click', () => {
      buttons.forEach((b) => b.setAttribute('aria-pressed', String(b === button)));
      select(index);
    }),
  );
}
choices('method', (index) => {
  useGroup = index === 1;
  compare();
});
choices('layout', (index) => {
  processes = index === 1;
  compare();
});
compare();
byId('comparison').hidden = false;

// Both values in a pair start at zero. Small values retain their exact labels.
/** @param {string} chartId @param {string} tableId @param {[number, number]} columns @param {number} max */
function paired(chartId, tableId, columns, max) {
  const table = tableById(tableId);
  const chart = byId(chartId);
  const legend = element('div', 'legend');
  for (const col of columns) legend.append(element('span', '', table.rows[0].cells[col].textContent));
  chart.append(legend);
  for (const row of table.tBodies[0].rows) {
    const pair = element('div', 'paired');
    pair.append(element('span', 'series', label(row)));
    for (const col of columns) {
      const line = element('div', 'reading');
      line.append(
        element('span', 'sr', table.rows[0].cells[col].textContent + ': '),
        track(ms(row, col), max),
        element('span', 'value', row.cells[col].textContent),
      );
      pair.append(line);
    }
    chart.append(pair);
  }
  chart.hidden = false;
}
paired('offload', 'http', [2, 3], 55);
paired('routing', 'ports', [1, 2], 55);
paired('documents', 'docs', [1, 2], 11);
drawBars(byId('go-plot'), tableById('go-data').tBodies[0].rows, 1, 55);
byId('go-plot').hidden = false;

/** @param {'task'|'tcp'} id */
function capacity(id) {
  const table = tableById(`${id}-data`);
  const plot = byId(`${id}-plot`);
  const menu = byId(`${id}-metric`);
  if (!(menu instanceof HTMLSelectElement)) throw new Error('Missing metric selector');
  for (const col of Array.from(table.rows[0].cells).slice(1)) {
    menu.add(new Option(col.textContent, String(col.cellIndex)));
  }
  const update = () => {
    const col = Number(menu.value);
    const rows = Array.from(table.tBodies[0].rows);
    plot.replaceChildren();
    drawBars(plot, rows, col, Math.max(...rows.map((row) => ms(row, col))));
    for (const value of plot.querySelectorAll('.value')) {
      value.textContent = Number(value.textContent).toLocaleString('en-US');
    }
  };
  menu.addEventListener('change', update);
  update();
}
const ram = byId('ram');
const payload = byId('payload');
if (!(ram instanceof HTMLInputElement && payload instanceof HTMLSelectElement))
  throw new Error('Missing budget inputs');
const estimate = () => {
  const gib = ram.valueAsNumber;
  const extra = Number(payload.value);
  const measured = gib === 6 && extra === 0;
  const rows = Array.from(tableById('budget-data').tBodies[0].rows);
  const counts = rows.map((row) =>
    measured ? ms(row, 3) : Math.floor(((gib * 1024 - ms(row, 1)) * 2 ** 20) / (ms(row, 2) + extra)),
  );
  const plot = byId('budget-bars');
  plot.replaceChildren();
  byId('ram-value').textContent = `${gib} GiB`;
  byId('projection').textContent = measured ? 'Measured in Docker' : 'Memory estimate only';
  const format = new Intl.NumberFormat('en-US', { notation: 'compact', maximumSignificantDigits: 3 });
  const delta = counts[0] - counts[1];
  const advantage = ((100 * delta) / counts[1]).toFixed(1);
  byId('budget-difference').textContent =
    `go.spawn ${measured ? 'held' : 'could hold'} about ${format.format(Math.abs(delta))} ${delta >= 0 ? 'more' : 'fewer'} tasks than asyncio.create_task (${advantage}%).`;
  rows.forEach((row, i) => {
    const bar = element('div', `bar ${row.className}`);
    bar.append(
      element('span', '', label(row)),
      track(counts[i], Math.max(...counts)),
      element('span', 'value', format.format(counts[i])),
    );
    plot.append(bar);
  });
};
ram.addEventListener('input', estimate);
payload.addEventListener('change', estimate);
byId('reset-budget').addEventListener('click', () => {
  ram.value = '6';
  payload.value = '0';
  estimate();
});
estimate();
byId('budget').hidden = false;
capacity('task');
capacity('tcp');
byId('capacity').hidden = false;

drawBars(byId('cpu-probe'), tableById('cpu-http').tBodies[0].rows, 1, 55);
byId('cpu-probe').hidden = false;

const reasons = [
  'Three workers could still answer the request.',
  'The request waited for a worker to finish sleeping.',
  'The blocking pool handled all four sleeps.',
];
/** @param {string} id @param {number} busy */
function showPool(id, busy) {
  const pool = byId(id);
  pool.replaceChildren();
  for (let i = 0; i < 4; i++)
    pool.append(element('b', i < busy ? 'busy' : '', i < busy ? 'Busy' : 'Free'));
}
/** @param {number} index */
function showMode(index) {
  showPool('workers', [1, 4, 0][index]);
  showPool('pool', index === 2 ? 4 : 0);
  byId('duration').textContent =
    `${tableById('http').tBodies[0].rows[2].cells[index + 1].textContent} ms`;
  byId('reason').textContent = reasons[index];
}
choices('modes', showMode);
showMode(1);
byId('modes').parentElement?.removeAttribute('hidden');
for (const details of document.querySelectorAll('main details')) {
  if (details instanceof HTMLDetailsElement) details.open = false;
}
