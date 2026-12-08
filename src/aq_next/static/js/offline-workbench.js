// Isolated UI. All examples below are bundled, synthetic, and held only in
// this document. Do not import terminal modules, use storage, or make requests.
const byId = (id) => document.getElementById(id);

function setupChooser() {
  // Keep supported terminal deep links, but never carry arbitrary query or
  // fragment data (including account hints) into either selected mode.
  const view = location.hash;
  if (/^#\/?(home|ledger|setup|strategy|team)$/.test(view)) {
    byId('offline-enter-paper').setAttribute('href', '?mode=paper' + view);
  }
}

const roleNotes = {
  team: '预设五角色已完成示例分析：继续观察，没有生成新订单。',
  market: '合成行情中，演示标的 A 的最近收盘价为 36.42 元。这不是实时行情。',
  fundamental: '本示例没有实时财务数据，不能推断真实公司的状况。',
  news: '公告源未接通，覆盖未知；这不代表没有公告。',
  counter: '合成行情不提供可成交性、来源授权或预期收益的证据。',
  synthesis: '预设结论是继续观察，不生成新订单。',
};

function setupDemo() {
  const scenario = byId('offline-scenario');
  const pause = byId('offline-pause');
  const panels = [...document.querySelectorAll('[data-offline-panel]')];
  const links = [...document.querySelectorAll('[data-offline-view]')];
  const dialogue = byId('offline-dialogue');
  const role = byId('offline-role');
  let paused = false;
  let draw = () => {};

  function showView({ focus = false } = {}) {
    const requested = location.hash.slice(1);
    if (requested === 'offline-main') return;
    const selected = panels.find((panel) => panel.id === requested) ?? panels[0];
    for (const panel of panels) panel.hidden = panel !== selected;
    for (const link of links) {
      if (link.dataset.offlineView === selected.id) link.setAttribute('aria-current', 'page');
      else link.removeAttribute('aria-current');
    }
    if (focus) {
      selected.querySelector('h1').focus({ preventScroll: true });
      window.scrollTo(0, 0);
    }
    draw();
  }

  function showRound() {
    const complete = scenario.value === 'done';
    const status = paused ? '已暂停' : complete ? '研究已完成' : '等待行情';
    byId('offline-round-status').textContent = status;
    pause.textContent = paused ? '恢复演示' : '暂停演示';
    pause.setAttribute('aria-pressed', String(paused));
    const note = byId('offline-round-note');
    note.dataset.tone = complete && !paused ? 'ready' : 'waiting';
    note.textContent = paused
      ? '只暂停了本页示例，不影响真实数据模拟盘。'
      : complete ? '样例：五个研究角色已完成示例分析，结论为继续观察。'
        : '样例：缺少决策日原始行情，因此这一轮不进入研究。';
    byId('offline-research-summary').textContent = paused ? '演示已暂停'
      : complete ? '已完成 · 继续观察' : '等待行情 · 尚未运行';
    byId('offline-research-note').textContent = complete
      ? '预设报告已展示。以下证据全部是合成或未知状态，不用于交易。'
      : '当前演示场景缺少决策日原始行情，未进入研究。以下仅展示报告样式。';
  }

  function reply(question) {
    const complete = scenario.value === 'done';
    const article = document.createElement('article');
    const title = document.createElement('strong');
    const body = document.createElement('p');
    title.textContent = role.selectedOptions[0].textContent + ' · ' + question;
    if (question.includes('区别')) {
      body.textContent = '模拟订单表示待撮合的请求，模拟成交表示已经匹配。本页不会创建两者。';
    } else if (question.includes('行情')) {
      body.textContent = '原始行情指指定交易日可核实的未复权价格。离线场景不会查找或验证真实数据。';
    } else if (question.includes('开始')) {
      body.textContent = paused ? '本页演示已暂停。恢复演示只会更改此页状态。'
        : complete ? roleNotes.team : '本页选择了等待行情场景，未开始示例研究。可切换到「研究已完成」查看结果。';
    } else if (question.includes('结论') || question.includes('证据')) {
      body.textContent = complete ? roleNotes[role.value] : '这个场景没有可引用的研究结论。切换到「研究已完成」可查看固定示例。';
    } else {
      body.textContent = '这是离线预设回复，没有连接模型，也不会操作账户。可体验「为什么没开始？」或「解释本轮结论」。';
    }
    article.append(title, body);
    dialogue.querySelector('.aqn-chat-prompt')?.remove();
    dialogue.append(article);
    while (dialogue.childElementCount > 12) dialogue.firstElementChild.remove();
    dialogue.scrollTop = dialogue.scrollHeight;
  }

  scenario.addEventListener('change', () => { paused = false; showRound(); });
  pause.addEventListener('click', () => { paused = !paused; showRound(); });
  for (const button of document.querySelectorAll('[data-offline-question]')) {
    button.addEventListener('click', () => reply(button.dataset.offlineQuestion));
  }
  byId('offline-chat').addEventListener('submit', (event) => {
    event.preventDefault();
    const input = event.currentTarget.querySelector('input');
    const question = input.value.trim();
    if (!question) return;
    reply(question);
    input.value = '';
  });
  draw = setupCandles();
  addEventListener('hashchange', () => showView({ focus: true }));
  showRound();
  showView();
}

function syntheticBars() {
  let seed = 85421;
  const random = () => {
    seed = (1664525 * seed + 1013904223) >>> 0;
    return seed / 4294967296;
  };
  const date = new Date(Date.UTC(2026, 6, 20));
  const daily = [];
  let close = 27.5;
  for (let i = 0; i < 90; i += 1) {
    while ([0, 6].includes(date.getUTCDay())) date.setUTCDate(date.getUTCDate() + 1);
    const stamp = date.toISOString().slice(0, 10);
    date.setUTCDate(date.getUTCDate() + 1);
    let open = close + (random() - .5) * .65;
    close = i === 89 ? 36.42 : i === 88 ? 35.80 : open + (random() - .44) * 1.35 + (i < 18 ? .09 : 0);
    if (i === 89) open = 35.87;
    if (i === 88) open = 36.05;
    daily.push({
      date: stamp, open, close, high: Math.max(open, close) + random() * .68 + .09,
      low: Math.min(open, close) - random() * .65 - .09, volume: 1800 + Math.round(random() * 7600),
    });
  }
  const weeks = new Map();
  for (const bar of daily) {
    const day = new Date(bar.date + 'T00:00Z');
    day.setUTCDate(day.getUTCDate() - (day.getUTCDay() + 6) % 7);
    const key = day.toISOString().slice(0, 10);
    const row = weeks.get(key);
    if (!row) weeks.set(key, { ...bar });
    else {
      row.date = bar.date;
      row.close = bar.close;
      row.high = Math.max(row.high, bar.high);
      row.low = Math.min(row.low, bar.low);
      row.volume += bar.volume;
    }
  }
  return { day: daily, week: [...weeks.values()] };
}

function setupCandles() {
  const canvas = byId('offline-candles');
  const ctx = canvas.getContext('2d');
  if (!ctx) return () => {};
  const quote = byId('offline-quote');
  const buttons = [...document.querySelectorAll('[data-offline-period]')];
  const ma = byId('offline-ma');
  const bars = syntheticBars();
  const defaultRange = { day: 50, week: 18 };
  let period = 'day';
  let range = defaultRange.day;
  let moving = true;
  let selected = null;
  let pointerY = null;
  let pending = false;
  const count = () => Math.min(range, bars[period].length);
  const showPrice = (value) => value.toFixed(2);
  const number = new Intl.NumberFormat('zh-CN');

  function draw() {
    if (pending) return;
    pending = true;
    requestAnimationFrame(() => { pending = false; paint(); });
  }

  function bounds(width, height) {
    return { left: 9, right: width - 48, top: 13, bottom: height - 81, volume: height - 24 };
  }

  function paint() {
    const width = canvas.clientWidth;
    const height = canvas.clientHeight;
    if (width < 80 || height < 100) return;
    const pixel = Math.min(2, window.devicePixelRatio || 1);
    canvas.width = Math.round(width * pixel);
    canvas.height = Math.round(height * pixel);
    ctx.setTransform(pixel, 0, 0, pixel, 0, 0);
    const all = bars[period];
    const rows = all.slice(-range);
    const first = all.length - rows.length;
    const box = bounds(width, height);
    const step = (box.right - box.left) / rows.length;
    const bodyWidth = Math.min(12, Math.max(2, step * .55));
    const x = (i) => box.left + (i + .5) * step;
    const mean = (end, size) => end + 1 < size
      ? null : all.slice(end + 1 - size, end + 1).reduce((sum, row) => sum + row.close, 0) / size;
    const averages = moving ? [5, 20].map((n) => rows.map((_, i) => mean(first + i, n))) : [];
    const values = [...rows.flatMap((bar) => [bar.low, bar.high]), ...averages.flat().filter((v) => v !== null)];
    const bottom = Math.min(...values) - .35;
    const top = Math.max(...values) + .35;
    const y = (price) => box.bottom - (price - bottom) / (top - bottom) * (box.bottom - box.top);
    const maximumVolume = Math.max(...rows.map((row) => row.volume));
    const yVolume = (volume) => box.volume - volume / maximumVolume * 41;

    function line(ax, ay, bx, by, color, dash = []) {
      ctx.strokeStyle = color;
      ctx.setLineDash(dash);
      ctx.beginPath();
      ctx.moveTo(ax, ay);
      ctx.lineTo(bx, by);
      ctx.stroke();
      ctx.setLineDash([]);
    }

    ctx.font = '11px system-ui, sans-serif';
    ctx.textBaseline = 'middle';
    for (let i = 0; i <= 5; i += 1) {
      const price = bottom + (top - bottom) * i / 5;
      const h = y(price);
      line(box.left, h, box.right, h, '#e8eeea');
      ctx.fillStyle = '#52665c';
      ctx.fillText(showPrice(price), box.right + 5, h);
    }
    line(box.left, box.volume, box.right, box.volume, '#dce7e0');
    const labelStep = Math.ceil(rows.length / (width > 440 ? 7 : 4));
    rows.forEach((bar, i) => {
      const color = bar.close >= bar.open ? '#b54c53' : '#188166';
      const left = x(i) - bodyWidth / 2;
      line(x(i), y(bar.high), x(i), y(bar.low), color);
      ctx.fillStyle = color;
      ctx.fillRect(left, Math.min(y(bar.open), y(bar.close)), bodyWidth, Math.max(1, Math.abs(y(bar.open) - y(bar.close))));
      ctx.globalAlpha = .48;
      ctx.fillRect(left, yVolume(bar.volume), bodyWidth, box.volume - yVolume(bar.volume));
      ctx.globalAlpha = 1;
      if (i % labelStep === 0) {
        ctx.fillStyle = '#56665e';
        ctx.fillText(bar.date.slice(5), Math.max(3, x(i) - 13), box.volume + 12);
      }
    });
    averages.forEach((points, i) => {
      let previous = null;
      points.forEach((price, index) => {
        if (price === null) return;
        if (previous !== null) line(x(previous), y(points[previous]), x(index), y(price), i ? '#7566a9' : '#a88131');
        previous = index;
      });
    });
    const index = Math.max(0, Math.min(rows.length - 1, selected ?? rows.length - 1));
    if (selected !== null) {
      line(x(index), box.top, x(index), box.volume, '#687b70', [4, 4]);
      if (pointerY !== null && box.top <= pointerY && pointerY <= box.bottom) {
        line(box.left, pointerY, box.right, pointerY, '#687b70', [4, 4]);
      }
    }
    const fixed = rows.at(-1).close;
    line(box.left, y(fixed), box.right, y(fixed), '#39786a', [3, 4]);
    ctx.fillStyle = '#154638';
    ctx.fillRect(box.right, y(fixed) - 8, width - box.right, 16);
    ctx.fillStyle = '#fff';
    ctx.fillText(showPrice(fixed), box.right + 5, y(fixed));
    const bar = rows[index];
    const label = period === 'day' ? '日 K' : '周 K';
    quote.textContent = label + ' · ' + bar.date + '　开 ' + showPrice(bar.open) + '　高 '
      + showPrice(bar.high) + '　低 ' + showPrice(bar.low) + '　收 ' + showPrice(bar.close)
      + '　量 ' + number.format(bar.volume);
  }

  function clearCursor() { selected = null; pointerY = null; }
  function zoom(delta) {
    range = Math.max(period === 'day' ? 15 : 5, Math.min(bars[period].length, range + delta));
    clearCursor();
    draw();
  }
  for (const button of buttons) {
    button.addEventListener('click', () => {
      period = button.dataset.offlinePeriod;
      range = defaultRange[period];
      clearCursor();
      for (const candidate of buttons) candidate.setAttribute('aria-pressed', String(candidate === button));
      draw();
    });
  }
  ma.addEventListener('click', () => {
    moving = !moving;
    ma.setAttribute('aria-pressed', String(moving));
    draw();
  });
  byId('offline-zoom-in').addEventListener('click', () => zoom(period === 'day' ? -8 : -3));
  byId('offline-zoom-out').addEventListener('click', () => zoom(period === 'day' ? 8 : 3));
  byId('offline-chart-reset').addEventListener('click', () => {
    range = defaultRange[period];
    moving = true;
    ma.setAttribute('aria-pressed', 'true');
    clearCursor();
    draw();
  });
  canvas.addEventListener('pointermove', (event) => {
    const box = bounds(canvas.clientWidth, canvas.clientHeight);
    selected = Math.max(0, Math.min(count() - 1, Math.floor((event.offsetX - box.left) / (box.right - box.left) * count())));
    pointerY = event.offsetY;
    draw();
  });
  canvas.addEventListener('pointerleave', () => { clearCursor(); draw(); });
  canvas.addEventListener('wheel', (event) => {
    if (event.ctrlKey || event.deltaY === 0) return;
    event.preventDefault();
    zoom((period === 'day' ? 5 : 2) * Math.sign(event.deltaY));
  }, { passive: false });
  canvas.addEventListener('keydown', (event) => {
    if (!['ArrowLeft', 'ArrowRight'].includes(event.key)) return;
    event.preventDefault();
    selected = Math.max(0, Math.min(count() - 1, (selected ?? count() - 1) + (event.key === 'ArrowLeft' ? -1 : 1)));
    pointerY = null;
    draw();
  });
  if (typeof ResizeObserver === 'function') new ResizeObserver(draw).observe(canvas);
  else addEventListener('resize', draw);
  return draw;
}

if (document.body.dataset.offlinePage === 'chooser') setupChooser();
else if (document.body.dataset.offlinePage === 'demo') setupDemo();
