// Account-local uploaded replay input. Importing never starts research or trading.
const MAX_BYTES = 450000;
const FIELDS = ['timestamp', 'open', 'high', 'low', 'close', 'volume', 'amount'];
const DATE = /^\d{4}-\d{2}-\d{2}$/;
const SYMBOL = /^\d{6}\.(SH|SZ|BJ)$/;

function fail(message) { throw new Error(message); }

export function buildMinuteImportPayload(label, entries) {
  if (!label.trim() || label.trim().length > 80) fail('请填写 1–80 字的数据集名称。');
  if (!Array.isArray(entries) || !entries.length || entries.length > 64) fail('每批请选择 1–64 个 CSV 或 XLSX 文件。');
  const scopes = new Set();
  const normalized = entries.map((entry) => {
    if (!/^\d{6}$/.test(entry.symbol) || !['SSE', 'SZSE', 'BSE'].includes(entry.exchange)) fail('请为每个文件填写六位证券代码并选择市场。');
    const day = new Date(entry.trade_date + 'T00:00:00Z');
    if (!DATE.test(entry.trade_date) || !Number.isFinite(day.valueOf()) || day.toISOString().slice(0, 10) !== entry.trade_date) fail('请为每个文件填写有效交易日期。');
    const scope = `${entry.exchange}:${entry.symbol}:${entry.trade_date}`;
    if (scopes.has(scope)) fail('同一证券的同一交易日只能上传一个文件。');
    scopes.add(scope);
    if (!/^USER_[A-Z0-9][A-Z0-9_.-]{0,58}$/.test(entry.source_id)) fail('来源标识须以 USER_ 开头，后接大写字母、数字、点、横线或下划线。');
    if (entry.timezone_name !== 'Asia/Shanghai' || !['START', 'END'].includes(entry.timestamp_basis)
        || !['SHARE', 'LOT_100'].includes(entry.volume_unit)) fail('请明确时间标记和成交量单位。');
    const spreadsheet = Object.hasOwn(entry, 'xlsx_base64');
    let content;
    if (spreadsheet) {
      if (Object.hasOwn(entry, 'csv_text') || typeof entry.xlsx_base64 !== 'string'
          || !entry.xlsx_base64 || entry.xlsx_base64.length % 4 !== 0
          || !/^[A-Za-z0-9+/]+={0,2}$/.test(entry.xlsx_base64)) fail('Excel 文件内容无效，不能同时提交 CSV 内容。');
      if (typeof entry.sheet_name !== 'string' || !entry.sheet_name.trim() || entry.sheet_name.length > 31) fail('请为每个 Excel 文件填写准确的工作表名称。');
      content = { xlsx_base64: entry.xlsx_base64, sheet_name: entry.sheet_name };
    } else {
      if (typeof entry.csv_text !== 'string' || !entry.csv_text.trim()) fail('CSV 文件不能为空。');
      content = { csv_text: entry.csv_text };
    }
    const fields = {};
    for (const key of FIELDS) {
      const value = entry.fields?.[key]?.trim();
      if (!value && key !== 'amount') fail('请填写时间、开高低收和成交量对应的列名。');
      if (value) fields[key] = value;
    }
    if (new Set(Object.values(fields)).size !== Object.keys(fields).length) fail('不同字段不能映射到同一列。');
    return { ...content, source_id: entry.source_id, symbol: entry.symbol,
      exchange: entry.exchange, trade_date: entry.trade_date, timezone_name: entry.timezone_name,
      timestamp_basis: entry.timestamp_basis, volume_unit: entry.volume_unit, fields };
  });
  const payload = { label: label.trim(), entries: normalized };
  if (new TextEncoder().encode(JSON.stringify(payload)).length > MAX_BYTES) fail('本批上传内容超过 450 KB，请减少文件数量或缩小数据区间。');
  return payload;
}

export function validateMinuteDataset(value) {
  if (!value || typeof value.dataset_id !== 'string' || !/^[A-Za-z0-9_-]{1,160}$/.test(value.dataset_id)
      || typeof value.label !== 'string' || !value.label || value.label.length > 80
      || !Array.isArray(value.symbols) || !value.symbols.length || !value.symbols.every(s => SYMBOL.test(s))
      || !DATE.test(value.start_date) || !DATE.test(value.end_date) || value.start_date > value.end_date
      || !Number.isSafeInteger(value.bar_count) || value.bar_count < 1
      || typeof value.evidence_class !== 'string' || !value.evidence_class
      || value.paper_data_eligible !== false) fail('数据集摘要无效，尚未选择任何本地数据。');
  return value;
}

export function minuteReplayReportHtml(report) {
  if (!report?.minute_dataset_id) return '';
  const escape = value => String(value ?? '未知').replace(/[&<>"']/g,
    char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[char]));
  const receipt = report.minute_replay_input;
  const inputs = Array.isArray(receipt?.inputs) ? receipt.inputs : [];
  const unknown = value => value === 'UNKNOWN' || value == null ? '未知' : escape(value);
  return `<div class="stack-2"><h3 class="card-title">本次回测的本地分钟数据</h3>
    <p class="field-hint">数据集 ${escape(report.minute_dataset_id)} · 内容摘要 ${escape(report.minute_dataset_digest)}</p>
    <p class="field-hint">来源授权：${unknown(receipt?.rights_status)}；发布时间：${unknown(receipt?.publisher_available_at_status)}。仅作历史回放，不代表实时行情接入或真实委托排队。</p>
    <div class="table-wrap"><table class="table"><thead><tr><th>证券</th><th>日期</th><th>来源</th><th>分钟记录数</th><th>文件来源与 SHA-256</th></tr></thead>
    <tbody>${inputs.map(input => {
      const xlsx = input.xlsx_provenance;
      const source = xlsx?.source_format === 'XLSX'
        ? `工作表：${escape(xlsx.sheet_name)}<br>原工作簿：${escape(xlsx.workbook_sha256)}<br>转换后 CSV：${escape(xlsx.normalized_csv_sha256)}`
        : `原 CSV：${escape(input.source_file_sha256)}`;
      return `<tr><td>${escape(input.symbol)}</td><td>${escape(input.trade_date)}</td><td>${escape(input.source_id)}</td><td>${escape(input.bar_count)}</td><td>${source}</td></tr>`;
    }).join('')}</tbody></table></div>
    ${inputs.length ? '' : '<p class="field-hint">未取得逐文件来源记录。</p>'}</div>`;
}

export function minuteReplayPanelHtml() {
  return `<div id="bt-minute-panel" class="stack-2">
    <div class="field"><label for="bt-minute-dataset">回测数据</label>
      <select id="bt-minute-dataset" class="input"><option value="">已配置的数据源</option></select>
      <button id="bt-minute-refresh" class="btn" type="button">读取已导入数据</button>
      <p id="bt-minute-summary" class="field-hint"></p></div>
    <details><summary>导入本地分钟 CSV / Excel</summary>
      <p class="field-hint">每个文件对应一个证券、一个交易日；可一次选择多日、多证券文件。CSV 使用 UTF-8 编码；Excel 支持 XLSX，需填写准确工作表名称。暂不支持 XLS、XLSM 和公式数据。本批编码后请求最多 450 KB。导入只保存数据，不会运行回测或交易。</p>
      <div class="grid-2">
        <div class="field"><label for="bt-minute-label">数据集名称</label><input id="bt-minute-label" class="input" maxlength="80"></div>
        <div class="field"><label for="bt-minute-source">来源标识</label><input id="bt-minute-source" class="input" value="USER_CSV" maxlength="64"></div>
        <div class="field"><label for="bt-minute-basis">时间列代表</label><select id="bt-minute-basis" class="input"><option value="">请选择</option><option value="START">分钟开始时间</option><option value="END">分钟结束时间</option></select></div>
        <div class="field"><label for="bt-minute-volume">成交量单位</label><select id="bt-minute-volume" class="input"><option value="">请选择</option><option value="SHARE">股</option><option value="LOT_100">手（100 股）</option></select></div>
      </div>
      <p class="field-hint">时间统一按上海时区解释。填写下列字段在所有本批文件中的列名：</p>
      <div class="grid-2">${FIELDS.map((field, index) => `<div class="field"><label for="bt-minute-col-${field}">${['时间', '开盘', '最高', '最低', '收盘', '成交量', '成交额（可选）'][index]}</label><input id="bt-minute-col-${field}" class="input" value="${field === 'amount' ? '' : field}"></div>`).join('')}</div>
      <div class="field"><label for="bt-minute-files">选择 CSV / XLSX 文件</label><input id="bt-minute-files" type="file" accept=".csv,.xlsx,text/csv,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" multiple></div>
      <div id="bt-minute-rows" class="stack-2"></div>
      <button id="bt-minute-import" class="btn" type="button">导入数据集</button>
    </details>
    <p class="field-hint">本地数据用于历史回放；来源授权与发布时间未核实，分钟成交无法还原真实委托排队。导入成功不代表已接通实时行情。</p>
    <p id="bt-minute-message" class="field-hint" role="status" aria-live="polite"></p>
  </div>`;
}

export function mountMinuteReplayPanel(host, { post, onSelect }) {
  if (!host) return;
  const get = id => host.querySelector('#' + id);
  const select = get('bt-minute-dataset');
  const message = get('bt-minute-message');
  let datasets = new Map();
  let files = [];
  let busy = false;
  let sequence = 0;
  const alive = () => host.isConnected;
  const showError = error => { if (alive()) message.textContent = error.message || '导入失败，请检查文件及字段。'; };
  function selection() {
    const value = datasets.get(select.value);
    get('bt-minute-summary').textContent = value
      ? `${value.label} · ${value.symbols.join('、')} · ${value.start_date} 至 ${value.end_date} · ${value.bar_count} 条分钟记录 · 历史回放`
      : '';
    if (value) onSelect(value);
  }
  function setBusy(value) {
    busy = value;
    for (const control of host.querySelectorAll('button,input,select')) control.disabled = value;
  }
  function renderList(values, preferred = select.value) {
    if (!Array.isArray(values)) fail('无法读取账户数据集列表。');
    const verified = values.map(validateMinuteDataset);
    datasets = new Map(verified.map(value => [value.dataset_id, value]));
    select.replaceChildren(new Option('已配置的数据源', ''));
    for (const value of verified) select.add(new Option(`${value.label}（${value.start_date}–${value.end_date}）`, value.dataset_id));
    select.value = datasets.has(preferred) ? preferred : '';
    selection();
  }
  async function refresh() {
    if (busy) return;
    const current = ++sequence;
    setBusy(true);
    try {
      const result = await post('/api/workbench/minute_replay_list', {});
      if (!alive() || current !== sequence) return;
      renderList(result?.datasets);
      message.textContent = datasets.size ? `当前账户已保存 ${datasets.size} 个数据集。` : '当前账户还没有导入的数据集。';
    } catch (error) { showError(error); }
    finally { if (alive()) setBusy(false); }
  }
  select.addEventListener('change', selection);
  get('bt-minute-refresh').addEventListener('click', refresh);
  get('bt-minute-files').addEventListener('change', event => {
    files = Array.from(event.target.files || []);
    const rows = get('bt-minute-rows');
    rows.replaceChildren();
    for (const [index, file] of files.entries()) {
      const row = document.createElement('div');
      const title = document.createElement('p');
      title.textContent = file.name;
      const controls = document.createElement('div');
      controls.className = 'grid-2';
      controls.innerHTML = `<div class="field"><label for="bt-minute-symbol-${index}">六位证券代码</label><input id="bt-minute-symbol-${index}" class="input" maxlength="6" inputmode="numeric"></div>
        <div class="field"><label for="bt-minute-exchange-${index}">市场</label><select id="bt-minute-exchange-${index}" class="input"><option value="">请选择</option><option value="SSE">上海（主板 / 科创板）</option><option value="SZSE">深圳（主板 / 创业板）</option><option value="BSE">北京</option></select></div>
        <div class="field"><label for="bt-minute-date-${index}">交易日期</label><input id="bt-minute-date-${index}" class="input" type="date"></div>
        ${/\.xlsx$/i.test(file.name) ? `<div class="field"><label for="bt-minute-sheet-${index}">准确工作表名称</label><input id="bt-minute-sheet-${index}" class="input" maxlength="31" placeholder="例如：Sheet1"></div>` : ''}`;
      row.append(title, controls);
      rows.append(row);
    }
  });
  get('bt-minute-import').addEventListener('click', async () => {
    if (busy) return;
    setBusy(true);
    try {
      if (!files.length || files.length > 64 || files.reduce((size, file) => size + file.size, 0) > MAX_BYTES) fail('请选择 1–64 个 CSV / XLSX 文件，总大小不超过 450 KB。');
      const fields = Object.fromEntries(FIELDS.map(field => [field, get('bt-minute-col-' + field).value]));
      const entries = [];
      for (const [index, file] of files.entries()) {
        if (!/\.(csv|xlsx)$/i.test(file.name)) fail('目前仅支持 CSV 和 XLSX 文件。');
        const bytes = new Uint8Array(await file.arrayBuffer());
        let content;
        if (/\.xlsx$/i.test(file.name)) {
          let binary = '';
          for (let offset = 0; offset < bytes.length; offset += 8192) {
            binary += String.fromCharCode(...bytes.subarray(offset, offset + 8192));
          }
          content = { xlsx_base64: btoa(binary), sheet_name: get('bt-minute-sheet-' + index).value };
        } else {
          content = { csv_text: new TextDecoder('utf-8', { fatal: true }).decode(bytes) };
        }
        entries.push({ ...content, source_id: get('bt-minute-source').value.trim(), fields,
          symbol: get('bt-minute-symbol-' + index).value.trim(), exchange: get('bt-minute-exchange-' + index).value,
          trade_date: get('bt-minute-date-' + index).value, timezone_name: 'Asia/Shanghai',
          timestamp_basis: get('bt-minute-basis').value, volume_unit: get('bt-minute-volume').value });
      }
      const payload = buildMinuteImportPayload(get('bt-minute-label').value, entries);
      if (!alive()) return;
      const result = await post('/api/workbench/minute_replay_import', payload);
      if (!alive()) return;
      const value = validateMinuteDataset(result?.dataset);
      const merged = new Map(datasets); merged.set(value.dataset_id, value);
      renderList([...merged.values()], value.dataset_id);
      message.textContent = '导入成功，已选中此数据集。请设置本金并点击“启动回测”。';
      files = []; get('bt-minute-files').value = ''; get('bt-minute-rows').replaceChildren();
    } catch (error) { showError(error); }
    finally { if (alive()) setBusy(false); }
  });
  // Only list stored metadata here. No inference, market fetch or backtest starts.
  void refresh();
}
