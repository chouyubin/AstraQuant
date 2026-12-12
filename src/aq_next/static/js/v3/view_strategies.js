import {
  SB, read, write, query, esc, known, empty, action, formData, table, timestamp, validSymbol, errorText,
} from './app_shell.js';

const RULES = {
  min_volume_ratio: '最低量比', max_volume_ratio: '最高量比', pe_max: '市盈率上限',
  rsi_min: 'RSI 下限', rsi_max: 'RSI 上限', exclude_st: '排除 ST / 风险警示',
  ma20_gt_ma60: '中期趋势向上 (MA20>MA60)', positive_ma20_slope: 'MA20 斜率为正',
  ma5_gt_ma10_gt_ma20: '均线多头排列 (MA5>MA10>MA20)',
  distance_to_60d_high_min_pct: '距 60 日高点下限 (%)',
  distance_to_60d_high_max_pct: '距 60 日高点上限 (%)',
  positive_main_net_inflow: '主力资金净流入', strong_sector: '强势领涨板块',
  positive_growth: '业绩正增长', positive_pe: '市盈率为正', no_risk_flags: '无财务/公告风险标记',
  above_ma20_or_golden_cross: '站上 MA20 或均线金叉',
};
const ruleLabel = key => Object.hasOwn(RULES, key) ? RULES[key] : '其他条件';
const radarMetrics = ['MA5 / MA20 位置', 'MA20 斜率', '距 60 日高点', '操作结论与点位'];

function resultCard(name, result, universe) {
  const times = [...new Set(universe.map(row => row.observed_at).filter(Boolean))].sort();
  const observed = times.length ? [times[0], ...(times.length > 1 ? [times.at(-1)] : [])].map(timestamp).join(' 至 ') : '未知';
  const research = row => validSymbol(row.symbol)
    ? `<button type="button" data-research="${esc(row.symbol)}">看图研究</button>` : '';
  const rows = result.radars || result.candidates;
  return `<section class="v3-subcard"><h3>${known(name)}</h3><p>扫描标的数 ${known(result.total_scanned, '未知')} · 符合数 ${known(result.matched_count, result.radars ? '体检无筛选条件' : '未知')} · 数据时点 ${observed}</p>
    ${result.radars ? table(['证券', '体检结果', '来源', '研究'], rows?.map(row =>
      [known(row.symbol), known(row.summary_line), `${known(row.source)} · ${timestamp(row.observed_at)}`, research(row)]), '暂无体检记录')
      : table(['证券', '名称', '评分', '通过条件', '研究'], rows?.map(row =>
        [known(row.symbol), known(row.name), known(row.score), esc(Object.keys(row.matched_evidence || {}).map(ruleLabel).join('、')), research(row)]), '暂无符合条件的证券')}
    ${result.rejected_summary && Object.keys(result.rejected_summary).length ? `<details><summary>未通过的筛选条件</summary>
      <ul class="v3-list">${Object.entries(result.rejected_summary).map(([key, count]) =>
        `<li>${esc(ruleLabel(key))} · ${known(count)}</li>`).join('')}</ul></details>` : ''}</section>`;
}

export function mountStrategies(host, context) {
  const presetsPath = SB + '/strategies/presets';
  host.className = 'v3-view';
  host.innerHTML = `<div class="v3-page-head"><h1>策略与因子库</h1></div>
    <section class="v3-panel"><div class="v3-panel-head"><h2>策略组合</h2><span data-active-count></span></div>
      <form class="v3-panel-body" data-activate><div class="v3-preset-grid" data-presets></div>
      <button type="submit" class="v3-primary" disabled>保存启用组合</button></form></section>
    <div class="v3-grid v3-two">
      <section class="v3-panel"><div class="v3-panel-head"><h2>新建自定义策略</h2></div>
        <form class="v3-panel-body" data-create>
          <div class="v3-grid v3-two"><label>策略代号<input name="id" required maxlength="64" placeholder="my-screen"></label>
          <label>策略名称<input name="name" required maxlength="64" placeholder="趋势条件"></label></div>
          <label>自然语言条件<textarea name="prompt" rows="2" placeholder="量比至少1.5且RSI40至65且排除ST"></textarea></label>
          <details><summary>使用结构化条件</summary><div class="v3-grid v3-two">${Object.entries(RULES).map(([key, label]) =>
            !/^(?:min_volume|max_volume|pe_max|rsi_|distance_to_)/.test(key)
              ? `<label class="v3-check"><input type="checkbox" name="${key}">${esc(label)}</label>`
              : `<label>${esc(label)}<input type="number" name="${key}" step="any"></label>`).join('')}</div></details>
          <button type="submit" class="v3-primary">保存自定义策略</button>
        </form></section>
      <section class="v3-panel"><div class="v3-panel-head"><h2>试跑与持仓体检</h2><span class="v3-tag">只读</span></div>
        <form class="v3-panel-body" data-run><label>指定证券（可选）
          <input name="symbols" maxlength="300" placeholder="600000.SH, 000001.SZ"></label>
          <p class="v3-muted">留空使用持仓和自选，持仓体检只读取当前持仓。试跑读取最多 12 只证券的日线。</p>
          <div class="v3-actions"><button type="submit" name="run" value="active" class="v3-primary">试跑已启用组合</button>
          <button type="submit" name="run" value="holding_radar">持仓体检</button></div>
        </form></section>
    </div>
    <p class="v3-inline-status" role="status" data-status></p><div class="v3-grid v3-two" data-results></div>
    <section class="v3-panel"><div class="v3-panel-head"><h2>因子文件</h2><code>workspace/factors/</code></div>
      <div class="v3-panel-body" data-factors></div></section>`;
  const cardHost = host.querySelector('[data-presets]');
  const status = host.querySelector('[data-status]');
  const results = host.querySelector('[data-results]');
  const factors = host.querySelector('[data-factors]');
  let config;
  let busy = false;

  function paint(data) {
    if (!Array.isArray(data?.presets) || !Array.isArray(data.active_preset_ids)) throw new Error('策略配置未读回');
    config = data;
    host.querySelector('[data-active-count]').textContent = `${data.active_preset_ids.length} 套启用`;
    host.querySelector('[data-activate] button[type="submit"]').disabled = false;
    cardHost.innerHTML = data.presets.map(row => `<article class="v3-preset" data-preset-id="${esc(row.preset_id)}">
      <div class="v3-row"><label class="v3-check"><input type="checkbox" name="preset" value="${esc(row.preset_id)}"
      ${data.active_preset_ids.includes(row.preset_id) ? ' checked' : ''}>${known(row.name)}</label>
      <span class="v3-tag">${row.builtin ? '内置' : '自定义'}</span></div>
      <p>${known(row.operation || row.prompt, '')}</p>
      <div class="v3-chips">${(row.preset_id === 'holding_radar' ? radarMetrics.map(label => [label, true])
        : Object.entries(row.rules || {}).map(([key, value]) => [ruleLabel(key), value])).map(([label, value]) =>
        `<span class="v3-tag">${esc(label)}${value === true ? '' : ` · ${known(value)}`}</span>`).join('') || '暂无结构化条件'}</div>
      ${row.builtin ? '' : `<button type="button" class="v3-danger" data-delete="${esc(row.preset_id)}">删除</button>`}</article>`).join('');
  }

  function execute(button, run) {
    if (busy) return;
    busy = true;
    void action(button, status, run).finally(() => { busy = false; });
  }

  async function loadUniverse(symbols, radar) {
    const sandbox = context.state?.local_sandbox;
    const positions = sandbox?.positions;
    const watchlist = sandbox?.multi_agent?.watchlist_items;
    if (radar && !Array.isArray(positions)) throw new Error('持仓未读取');
    if (!radar && !symbols && (!Array.isArray(positions) || !Array.isArray(watchlist))) throw new Error('持仓或自选未读取');
    const scope = radar ? positions.map(row => row.symbol)
      : symbols ? symbols.split(/[\s,，、]+/).filter(Boolean).map(value => value.toUpperCase())
        : [...positions, ...watchlist].map(row => row.symbol);
    const codes = [...new Set(scope)].slice(0, 12);
    if (!codes.length) throw new Error(radar ? '当前没有持仓' : '请指定证券或添加自选');
    if (codes.some(code => !validSymbol(code) && !/^\d{6}$/.test(code))) throw new Error('请输入有效的 A 股代码');
    const jobs = await Promise.allSettled(codes.map(async code => {
      const data = await read(query('/api/market-data', { symbol: code, interval: '1d', limit: 120 }));
      if (!validSymbol(data?.symbol) || !data.bars?.length) throw new Error('日线未读取');
      const position = positions?.find(row => row.symbol === data.symbol);
      const name = watchlist?.find(row => row.symbol === data.symbol)?.name;
      const latest = data.bars.at(-1);
      return { symbol: data.symbol, name: name || data.security?.name || '', bars: data.bars,
        source: data.data?.provider || latest.source, observed_at: latest.time || data.quote?.as_of, position };
    }));
    const rows = jobs.flatMap(job => job.status === 'fulfilled' ? [job.value] : []);
    const errors = jobs.flatMap((job, index) => job.status === 'rejected' ? [`${codes[index]} · ${errorText(job.reason)}`] : []);
    if (!rows.length) throw new Error(errors.join('；'));
    return { rows, errors, truncated: new Set(scope).size > codes.length };
  }

  host.addEventListener('submit', event => {
    event.preventDefault();
    const form = event.target;
    const fields = formData(form);
    if (form.matches('[data-activate]')) execute(event.submitter, async () => {
      const ids = fields.getAll('preset');
      const data = await write(presetsPath, { active_preset_ids: ids });
      paint(data);
      if (ids.length !== data.active_preset_ids.length || !ids.every(id => data.active_preset_ids.includes(id))) {
        throw new Error('启用组合读回不一致');
      }
      return '启用组合已读回';
    });
    if (form.matches('[data-create]')) execute(event.submitter, async () => {
      const rules = Object.fromEntries(Object.keys(RULES).filter(key => fields.get(key)).map(key =>
        [key, fields.get(key) === 'on' ? true : Number(fields.get(key))]));
      const prompt = String(fields.get('prompt')).trim();
      if (prompt && Object.keys(rules).length) throw new Error('请选择自然语言或结构化条件之一');
      const preset = { preset_id: String(fields.get('id')).trim(), name: String(fields.get('name')).trim(),
        ...(prompt ? { prompt } : { rules }) };
      const data = await write(presetsPath, { action: 'save', preset });
      paint(data);
      if (data.preset?.preset_id !== preset.preset_id) throw new Error('保存策略回执未确认');
      form.reset();
      return '自定义策略已保存';
    });
    if (form.matches('[data-run]')) execute(event.submitter, async () => {
      results.innerHTML = '';
      const radar = event.submitter?.value === 'holding_radar';
      if (!radar && !config?.active_preset_ids?.length) throw new Error('请先启用需要试跑的策略');
      const { rows, errors, truncated } = await loadUniverse(String(fields.get('symbols')).trim(), radar);
      const data = await write(presetsPath, { action: 'run', universe_rows: rows, ...(radar ? { preset_id: 'holding_radar' } : {}) });
      if (!data?.results || typeof data.results !== 'object') throw new Error('试跑结果未读取');
      const report = radar ? [['holding_radar', data.results]] : Object.entries(data.results);
      results.innerHTML = report.map(([id, result]) => resultCard(config?.presets?.find(row => row.preset_id === id)?.name || (radar ? '持仓体检' : '策略试跑'), result, rows)).join('');
      return [`已返回 ${report.length} 组评估`, errors.length ? `行情未读取：${errors.join('；')}` : '',
        truncated ? '本次试跑取前 12 只' : ''].filter(Boolean).join(' · ');
    });
  });

  host.addEventListener('click', event => {
    const research = event.target.closest('[data-research]')?.dataset.research;
    if (validSymbol(research)) context.openSymbol(research);
    const button = event.target.closest('[data-delete]');
    if (button && !busy && window.confirm('删除此自定义策略？')) execute(button, async () => {
      const data = await write(presetsPath, { action: 'delete', preset_id: button.dataset.delete });
      paint(data);
      if (data.deleted !== true) throw new Error('策略删除未确认');
      return '自定义策略已删除';
    });
  });

  cardHost.innerHTML = empty('读取策略…');
  factors.innerHTML = empty('读取因子…');
  void read(presetsPath).then(paint).catch(error => { cardHost.innerHTML = empty(errorText(error)); });
  void read(SB + '/memory/workspace').then(data => {
    const files = data?.workspace_files?.factors;
    factors.innerHTML = table(['文件', '大小（字节）', '修改时间'], files?.map(row =>
      [`<code>${known(row.path)}</code>`, known(row.size), timestamp(row.modified_at)]), files ? '暂无因子文件' : '因子文件未读取');
  }).catch(error => { factors.innerHTML = empty(errorText(error)); });
}
