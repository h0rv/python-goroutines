// All measured values come from the tables. They remain readable without JS.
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

/** @param {string} tag @param {string} text */
function textNode(tag, text) {
  const el = document.createElement(tag);
  el.textContent = text;
  return el;
}

/** @param {HTMLTableRowElement} row @param {number} col */
const value = (row, col) => Number(row.cells[col].textContent);

/** @param {HTMLElement} chart @param {HTMLTableRowElement[]} rows
 * @param {(row: HTMLTableRowElement) => number} metric
 * @param {Intl.NumberFormat} format @param {number} [max] */
function drawBars(chart, rows, metric, format, max = Math.max(...rows.map(metric))) {
  chart.replaceChildren();
  for (const row of rows) {
    const item = document.createElement('div');
    item.className = `bar ${row.className}`;
    const name = textNode('span', row.cells[0].textContent.split(',')[0]);
    const track = document.createElement('span');
    track.className = 'track';
    const fill = document.createElement('i');
    const n = metric(row);
    fill.style.width = `${100 * n / max}%`;
    track.append(fill);
    item.append(name, track, textNode('span', format.format(n)));
    chart.append(item);
  }
}

/** @param {string} id @param {(index: number) => void} select */
function choices(id, select) {
  const buttons = byId(id).querySelectorAll('button');
  buttons.forEach((button, index) => {
    button.addEventListener('click', () => {
      buttons.forEach((b) => b.setAttribute('aria-pressed', String(b === button)));
      select(index);
    });
    if (button.getAttribute('aria-pressed') === 'true') select(index);
  });
}

const ram = byId('ram');
const payload = byId('payload');
if (!(ram instanceof HTMLInputElement && payload instanceof HTMLSelectElement))
  throw new Error('Missing memory controls');
const memoryRows = Array.from(tableById('budget-data').tBodies[0].rows);
const counts = new Intl.NumberFormat('en-US');
const estimate = () => {
  const gib = ram.valueAsNumber;
  const extra = Number(payload.value);
  const measured = gib === 6 && extra === 0;
  byId('ram-value').textContent = `${gib} GiB`;
  byId('projection').textContent = measured ? 'Measured tasks below 6 GiB' : 'Estimated number of tasks';
  byId('reset-budget').hidden = measured;
  drawBars(byId('budget-bars'), memoryRows, (row) => {
    if (measured) return value(row, 3);
    const available = (gib * 1024 - value(row, 1)) * 2 ** 20;
    return Math.floor(available / (value(row, 2) + extra));
  }, counts);
};
ram.addEventListener('input', estimate);
payload.addEventListener('change', estimate);
byId('reset-budget').addEventListener('click', () => {
  ram.value = '6';
  payload.value = '0';
  ram.focus();
  estimate();
});
estimate();
byId('budget').hidden = false;

// Each row uses a task group or scope, with one submission per job.
const groupRows = Array.from(tableById('times').tBodies[0].rows);
const milliseconds = new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
/** @type {[number, string][]} */
const workloads = [
  [4, '32 jobs each summed 60,000 squares.'],
  [1, 'Each task yielded once.'],
  [5, '32 CPU jobs each paused for 2 ms three times.'],
  [6, 'The same 32 CPU jobs plus 96 sleeping tasks.'],
  [2, '4,096 tasks each slept for 2 ms.'],
  [3, '128 socket pairs, 32 round trips each.'],
];
choices('layout', (index) => {
  const layout = index === 1 ? 'processes' : 'threads';
  const rows = groupRows.filter(row => !row.dataset.layout || row.dataset.layout === layout);
  byId('context').textContent = `Median elapsed time (ms). asyncio and uvloop used four ${layout}. TonIO used four threads.`;
  const charts = byId('charts');
  charts.replaceChildren();
  for (const [col, description] of workloads) {
    const figure = document.createElement('figure');
    const bars = document.createElement('div');
    figure.append(textNode('h3', tableById('times').rows[0].cells[col].textContent),
      textNode('figcaption', description), bars);
    // Both loop layouts use the same scale for this workload.
    const max = Math.max(...groupRows.map(row => value(row, col)));
    drawBars(bars, rows, row => value(row, col), milliseconds, max);
    charts.append(figure);
  }
});
byId('comparison').hidden = false;

const tcp = tableById('tcp-data');
const metric = byId('tcp-metric');
if (!(metric instanceof HTMLSelectElement)) throw new Error('Missing TCP metric');
for (const col of Array.from(tcp.rows[0].cells).slice(1)) {
  metric.add(new Option(col.textContent, String(col.cellIndex)));
}
const drawTCP = () => drawBars(byId('tcp-plot'), Array.from(tcp.tBodies[0].rows),
  row => value(row, Number(metric.value)), counts);
metric.addEventListener('change', drawTCP);
drawTCP();
byId('capacity').hidden = false;

/** @param {string} id @param {number} busy */
function showPool(id, busy) {
  const pool = byId(id);
  pool.replaceChildren();
  for (let i = 0; i < 4; i++) {
    pool.append(textNode(i < busy ? 'b' : 'span', i < busy ? 'Busy' : 'Free'));
  }
}
choices('modes', (index) => {
  const direct = index === 0;
  showPool('workers', direct ? 4 : 0);
  showPool('pool', direct ? 0 : 4);
  const row = tableById('http').tBodies[0].rows[2];
  byId('duration').textContent = `${row.cells[direct ? 2 : 3].textContent} ms`;
  byId('explanation').textContent = direct
    ? 'All four async workers are sleeping. The fast request waits for one to wake up.'
    : 'The four threads in the blocking pool are sleeping. The async workers are free to answer the fast request.';
});
byId('experiment').hidden = false;
for (const details of document.querySelectorAll('main details')) {
  if (details instanceof HTMLDetailsElement) details.open = false;
}
