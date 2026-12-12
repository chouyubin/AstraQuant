import { newCommandKey } from '../api.js';
import {
  SB, WB, ROLES, read, write, action, formData, esc, known, empty, table, timestamp,
  modelOptions, modelRef, modelIdentity, errorText,
} from './app_shell.js';

const WX = '/api/personal-weixin/';

function normalizeDataSourcesHash() {
  if (window.location.hash === '#v3-data-sources') {
    window.history?.replaceState(null, '', '#/settings/data-sources');
  }
}
// The shell reads the first hash segment before mounting the settings view.
if (typeof window !== 'undefined' && window.history) {
  normalizeDataSourcesHash();
  window.addEventListener('hashchange', normalizeDataSourcesHash, true);
}
const MODEL_ROLES = {
  market_analyst: '行情分析师', fundamental_analyst: '基本面分析师', news_announcement_analyst: '新闻公告分析师',
  counter_reviewer: '反证评审', synthesizer: '组合决策',
};
const QR_ACTIVE = ['PREPARING', 'STARTING', 'QR_READY', 'VERIFY_CODE', 'SCANNED'];
const QR_LABELS = {
  PREPARING: '准备本机微信组件…', STARTING: '正在启动扫码会话…', QR_READY: '请用手机微信扫一扫并确认登录',
  VERIFY_CODE: '请输入手机微信显示的验证码', SCANNED: '已扫码，请在手机上确认',
  CONNECTED: '微信已登录，请在私聊发送绑定命令', FAILED: '扫码失败', CANCELLED: '扫码已取消',
};
const PROTOCOLS = {
  'openai-chat-completions': ['OpenAI 兼容', 'openai-compatible'],
  'anthropic-messages': ['Anthropic Messages', 'anthropic'],
  'google-gemini-generate-content': ['Gemini Generate Content', 'google-gemini'],
};
const boolLabel = value => value === true ? '开启' : value === false ? '关闭' : '未知';

export function mountSettings(host, context) {
  const browser = window;
  const POOL = SB + '/data-sources/pool';
  const modelRoles = { ...ROLES, ...MODEL_ROLES };
  host.className = 'v3-view';
  host.innerHTML = `<div class="v3-page-head"><h1>设置与连接</h1></div>
    <div class="v3-subtabs" aria-label="设置分组">
      <button type="button" data-settings-tab="models">模型与路由</button>
      <button type="button" data-settings-tab="data-sources">静默行情数据源池</button>
      <button type="button" data-settings-tab="weixin">个人微信与投递诊断</button>
    </div>
    <div data-settings-panel="models"><div class="v3-grid v3-two">
      <section class="v3-panel"><div class="v3-panel-head"><h2>模型连接</h2></div>
        <form class="v3-panel-body" data-service>
          <label>连接<select name="service_id"><option value="">新增连接</option></select></label>
          <div class="v3-grid v3-two"><label>连接名称<input name="display_name" required maxlength="80" placeholder="本地 LM Studio"></label>
          <label>接口协议<select name="protocol">${Object.entries(PROTOCOLS).map(([id, [label]]) =>
            `<option value="${id}">${esc(label)}</option>`).join('')}</select></label></div>
          <label>服务地址<input name="base_url" type="url" required maxlength="512" placeholder="http://127.0.0.1:1234/v1"></label>
          <div class="v3-grid v3-two"><label>主模型 ID<input name="quick_model" required maxlength="512"></label>
          <label>深度模型 ID<input name="deep_model" maxlength="512" placeholder="留空使用主模型"></label></div>
          <label>API Key<input name="api_key" type="password" autocomplete="new-password" maxlength="1024" placeholder="仅在本机输入"></label>
          <p class="v3-muted" data-key-status></p><div class="v3-actions">
          <label class="v3-check"><input name="enabled" type="checkbox" checked>启用</label>
          <label class="v3-check"><input name="clear_api_key" type="checkbox">清除已保存密钥</label>
          <button type="submit" class="v3-primary" disabled>保存模型连接</button></div>
          <p role="status" data-service-status></p>
        </form></section>
      <section class="v3-panel"><div class="v3-panel-head"><h2>模型路由</h2><span class="v3-tag" data-readback>路由待读取</span></div>
        <form class="v3-panel-body" data-routing-form><div data-routing-fields></div>
          <button type="submit" class="v3-primary" disabled>保存并读回路由</button><p role="status" data-routing-status></p></form>
      </section>
    </div></div>
    <section class="v3-panel" id="v3-data-sources" data-settings-panel="data-sources" hidden><div class="v3-panel-head"><h2>静默行情数据源池</h2></div>
      <div class="v3-panel-body v3-grid v3-two"><div><ol class="v3-source-list" data-pool></ol>
        <button class="v3-primary" type="button" data-save-pool disabled>保存优先级</button>
        <p role="status" data-pool-status></p></div>
        <form data-probe><label>测试证券<input name="symbol" required placeholder="600000.SH" maxlength="16"></label>
          <label class="v3-check"><input name="allow_network" type="checkbox">允许调用已配置的上游行情源</label>
          <p class="v3-muted">测试使用已保存的顺序。未勾选时仅检查容灾链顺序。</p>
          <button type="submit">实测静默故障转移</button><p role="status" data-probe-status></p>
          <div data-trace></div></form></div>
    </section>
    <section class="v3-panel" data-settings-panel="weixin" hidden><div class="v3-panel-head"><h2>个人微信连接与推送</h2><span data-weixin-badge class="v3-tag">状态未知</span></div>
      <div class="v3-panel-body"><div data-weixin-state></div>
        <form data-weixin-notify><div class="v3-actions">
          <label class="v3-check"><input name="notifications_enabled" type="checkbox" disabled>接收微信通知</label>
          <button type="submit" disabled>保存通知设置</button>
          <button type="button" data-wx="status">刷新微信状态</button>
          <button type="button" data-wx="enable">生成配对码</button>
          <button type="button" data-wx="qr-start">生成扫码二维码</button>
          <button type="button" data-wx="test-notification">发送测试通知</button>
          <button type="button" class="v3-danger" data-wx="disable">解除微信连接</button></div></form>
        <div data-qr></div><p role="status" data-weixin-status></p><section class="v3-subcard" data-delivery-diagnostics></section></div>
    </section>`;
  const serviceForm = host.querySelector('[data-service]');
  const serviceStatus = host.querySelector('[data-service-status]');
  const routingForm = host.querySelector('[data-routing-form]');
  const routingSubmit = routingForm.querySelector('button[type="submit"]');
  const routingStatus = host.querySelector('[data-routing-status]');
  const routingFields = host.querySelector('[data-routing-fields]');
  const readback = host.querySelector('[data-readback]');
  const poolHost = host.querySelector('[data-pool]');
  const poolStatus = host.querySelector('[data-pool-status]');
  const probeStatus = host.querySelector('[data-probe-status]');
  const savePool = host.querySelector('[data-save-pool]');
  const wxHost = host.querySelector('[data-weixin-state]');
  const wxStatus = host.querySelector('[data-weixin-status]');
  const wxForm = host.querySelector('[data-weixin-notify]');
  const qrHost = host.querySelector('[data-qr]');
  const servicesSelect = serviceForm.elements.namedItem('service_id');
  const notificationInput = wxForm.elements.namedItem('notifications_enabled');
  let services;
  let routing;
  let routingSaving = false;
  let pool;
  let order;
  let poolSaving = false;
  let wx;
  let qr;
  let pairing;
  let qrTimer;
  let qrVersion = 0;
  let pairingTimer;
  let wxBusy = false;
  let active = true;

  const diagnostics = host.querySelector('[data-delivery-diagnostics]');
  let settingsTab;
  let diagnosticsVersion = 0;

  async function loadDeliveryDiagnostics() {
    const version = ++diagnosticsVersion;
    diagnostics.innerHTML = empty('读取投递诊断…');
    try {
      const data = await write(SB + '/scheduled-tasks', { action: 'list' });
      if (!active || version !== diagnosticsVersion) return;
      if (!Array.isArray(data?.tasks)) throw new Error('定时投递诊断未读取');
      const runs = data.tasks.filter(row => row.notify_weixin);
      diagnostics.innerHTML = '<h3>主推送与 15 分钟补发诊断</h3>' +
        table(['任务', '主推送', '备用检查', '补发结果'], runs.map(row => {
          const run = row.latest_run;
          const status = { PENDING: '等待回执', DELIVERED: '已投递', FALLBACK_SENT: '已触发备用补发',
            UNAVAILABLE: '通道不可用', SUPERSEDED: '主推送已送达' };
          const check = run?.fallback_check_at || row.expected_fallback_check_at;
          return [known(row.name), known(status[run?.delivery_status] || run?.delivery_status, run ? '无投递回执' : '待首次运行'),
            check ? timestamp(check) : '尚未安排',
            known(status[run?.fallback_delivery_status] || run?.fallback_delivery_status || run?.fallback_error, '暂无补发回执')];
        }), '暂无启用微信推送的任务');
    } catch (error) {
      if (active && version === diagnosticsVersion) diagnostics.innerHTML = empty(errorText(error));
    }
  }

  function showTab(tab) {
    if (settingsTab === tab) return;
    settingsTab = tab;
    for (const panel of host.querySelectorAll('[data-settings-panel]')) panel.hidden = panel.dataset.settingsPanel !== tab;
    for (const button of host.querySelectorAll('[data-settings-tab]')) {
      button.setAttribute('aria-pressed', String(button.dataset.settingsTab === tab));
    }
    if (tab === 'weixin') void loadDeliveryDiagnostics();
  }

  function followSettingsHash() {
    const hash = window.location.hash;
    if (hash === '#v3-data-sources' || hash === '#/settings/data-sources') showTab('data-sources');
    else if (hash === '#/settings/weixin') showTab('weixin');
    else if (hash === '#/settings') showTab('models');
  }

  function fillService() {
    const selected = services?.find(row => row.service_id === servicesSelect.value);
    for (const field of ['display_name', 'base_url', 'quick_model', 'deep_model']) {
      serviceForm.elements.namedItem(field).value = selected?.[field] || '';
    }
    serviceForm.elements.namedItem('protocol').value = selected?.protocol || 'openai-chat-completions';
    serviceForm.elements.namedItem('api_key').value = '';
    serviceForm.elements.namedItem('clear_api_key').checked = false;
    serviceForm.elements.namedItem('enabled').checked = selected ? selected.enabled === true : true;
    host.querySelector('[data-key-status]').textContent = selected?.api_key_set === true ? '已保存密钥，留空保留当前值。' : '';
  }

  async function loadServices(selected = '') {
    const data = await write(WB + '/named_model_services', {});
    if (!Array.isArray(data?.services)) throw new Error('模型连接列表未读取');
    services = data.services;
    servicesSelect.innerHTML = '<option value="">新增连接</option>' + services.map(row =>
      `<option value="${esc(row.service_id)}">${known(row.display_name || row.service_id)}</option>`).join('');
    servicesSelect.value = selected;
    fillService();
    serviceForm.querySelector('button[type="submit"]').disabled = false;
  }

  function paintRouting(data) {
    if (!Array.isArray(data?.models) || !['single', 'per_role'].includes(data.model_routing_mode)) {
      routing = null;
      readback.textContent = '路由待读取';
      routingSubmit.disabled = true;
      return;
    }
    routing = data;
    const bind = (name, selected, placeholder) => `<select name="${name}">${modelOptions(data.models, selected, placeholder)}</select>`;
    const fallbacks = data.fallback_models || [];
    routingFields.innerHTML = `<div class="v3-grid v3-two"><label>模式<select name="mode">
      <option value="single"${data.model_routing_mode === 'single' ? ' selected' : ''}>单模型全包</option>
      <option value="per_role"${data.model_routing_mode === 'per_role' ? ' selected' : ''}>分角色定制</option></select></label>
      <label>主力模型${bind('primary', data.primary_model, '选择主力模型')}</label></div>
      <p data-single-mode${data.model_routing_mode === 'per_role' ? ' hidden' : ''}>当前为单模型全包模式，全部 9 个角色统一使用主力模型；切至『分角色定制』可逐一绑定。</p>
      <div data-role-bindings${data.model_routing_mode === 'single' ? ' hidden' : ''}><h3>角色绑定</h3><div class="v3-grid v3-two">${Object.entries(modelRoles).map(([id, label]) =>
        `<label>${label}${bind('role_' + id, data.role_model_bindings?.[id], '继承主力模型')}</label>`).join('')}</div></div>
      <h3>备选模型链</h3><div class="v3-grid v3-two">${Array.from({ length: Math.max(3, fallbacks.length + 1) }, (_, i) =>
        `<label>顺位 ${i + 1}${bind('fallback', fallbacks[i], '不使用')}</label>`).join('')}</div>`;
    readback.textContent = '配置已核对生效';
    routingSubmit.disabled = false;
  }

  function paintPool() {
    poolHost.innerHTML = Array.isArray(order) ? order.map((source, index) => {
      const row = pool.sources?.find(item => item.source === source);
      return `<li><div><strong>${known(source)}</strong><small>${known(row?.settings?.adapter_status || row?.probe_status)}</small></div>
        <div class="v3-actions"><button type="button" data-move="-1" data-index="${index}" aria-label="上移 ${esc(source)}"${index === 0 ? ' disabled' : ''}>↑</button>
        <button type="button" data-move="1" data-index="${index}" aria-label="下移 ${esc(source)}"${index === order.length - 1 ? ' disabled' : ''}>↓</button></div></li>`;
    }).join('') : '<li>数据源优先级未读取</li>';
    savePool.disabled = poolSaving || !order || order.join() === pool.source_order.join();
  }

  async function loadPool() {
    pool = await read(POOL);
    if (!Array.isArray(pool?.source_order)) throw new Error('数据源优先级未读取');
    order = [...pool.source_order];
    paintPool();
  }

  function paintWeixin() {
    host.querySelector('[data-weixin-badge]').textContent = !wx ? '状态未知'
      : wx.account_changed ? '账户已切换' : wx.bound === true ? '已绑定' : wx.enabled === true ? '等待绑定' : wx.enabled === false ? '未启用' : '状态未知';
    const delivery = wx?.last_delivery;
    const delivered = typeof delivery?.ok === 'boolean' ? (delivery.ok ? '已发送' : '发送失败') : '—';
    const pair = pairing?.expires > Date.now() && !wx?.bound ? pairing.code : null;
    wxHost.innerHTML = `<dl class="v3-facts"><dt>微信通知</dt><dd>${boolLabel(wx?.notifications_enabled)}</dd>
      <dt>本地网关</dt><dd>${known(wx?.gateway_state)} ${known(wx?.gateway_error, '')}</dd>
      <dt>最近推送</dt><dd>${esc(delivered)} ${delivery?.at ? timestamp(delivery.at * 1000) : ''} ${known(delivery?.error, '')}</dd></dl>
      ${pair ? `<p class="v3-subcard">在已连接的微信私聊中发送 <code>绑定 ${esc(pair)}</code>，然后刷新状态。</p>` : ''}`;
    notificationInput.disabled = !wx?.bound || wxBusy;
    wxForm.querySelector('button[type="submit"]').disabled = !wx?.bound || wxBusy;
    for (const button of wxForm.querySelectorAll('[data-wx]')) {
      const name = button.dataset.wx;
      button.disabled = wxBusy || (name === 'disable' && !wx?.enabled)
        || (name === 'enable' && wx?.bound === true)
        || (name === 'test-notification' && !(wx?.bound && wx.notifications_enabled))
        || (name === 'qr-start' && (!wx || QR_ACTIVE.includes(qr?.state)));
    }
  }

  function paintQr() {
    if (!qr) { qrHost.innerHTML = ''; delete qrHost.dataset.markup; return; }
    const url = qr.state === 'QR_READY' && /^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(qr.qr_data_url || '')
      ? qr.qr_data_url : null;
    const markup = `<div class="v3-subcard v3-qr"><p>${known(QR_LABELS[qr.state] || qr.state)} ${known(qr.error, '')}</p>
      ${url ? `<img src="${esc(url)}" alt="微信登录二维码" width="180" height="180">` : ''}
      ${qr.state === 'VERIFY_CODE' ? '<form data-verify><label>验证码<input name="code" required inputmode="numeric" pattern="[0-9]{1,16}" autocomplete="one-time-code"></label><button type="submit">提交验证码</button></form>' : ''}
      ${QR_ACTIVE.includes(qr.state) && qr.session_id ? '<button type="button" data-wx="qr-cancel">取消扫码</button>' : ''}</div>`;
    if (markup !== qrHost.dataset.markup) {
      qrHost.innerHTML = markup;
      qrHost.dataset.markup = markup;
    }
  }

  async function manageWeixin(name, payload = {}) {
    const data = await write(WX + name, payload, { timeoutMs: 15000 });
    if (typeof data?.enabled !== 'boolean' || typeof data.bound !== 'boolean') throw new Error('微信状态未确认');
    wx = data;
    context.refreshWeixin?.();
    notificationInput.checked = data.notifications_enabled === true;
    if (data.bound || !data.enabled || data.account_changed || data.pairing_expires_at * 1000 !== pairing?.expires) pairing = null;
    rememberPairing(data);
    paintWeixin();
    return data;
  }

  function rememberPairing(data) {
    const expires = Number(data?.pairing_expires_at) * 1000;
    if (!/^[a-f0-9]{8}$/i.test(data?.pairing_code || '') || !(expires > Date.now())) return;
    pairing = { code: data.pairing_code, expires };
    clearTimeout(pairingTimer);
    if (active) pairingTimer = setTimeout(paintWeixin, expires - Date.now());
  }

  async function requestQr(name, payload = {}) {
    clearTimeout(qrTimer);
    const version = ++qrVersion;
    const data = await write(WX + name, payload, { timeoutMs: 15000 });
    if (!active || version !== qrVersion) return;
    if (!Object.hasOwn(QR_LABELS, data?.state)) throw new Error('扫码状态未确认');
    if (name !== 'qr-start' && qr?.session_id && data.session_id !== qr.session_id) throw new Error('扫码会话已变化，请重新发起');
    qr = data;
    paintQr();
    paintWeixin();
    if (data.state === 'CONNECTED') {
      await manageWeixin('status');
      if (!wx?.bound && wx?.pairing_expires_at === data.pairing_expires_at) rememberPairing(data);
      paintWeixin();
    } else if (QR_ACTIVE.includes(data.state)) {
      qrTimer = setTimeout(() => {
        if (version !== qrVersion) return;
        void requestQr('qr-status').catch(error => {
          if (!active || version + 1 !== qrVersion) return;
          wxStatus.textContent = errorText(error);
          qr = { ...qr, state: 'FAILED' };
          paintQr();
          paintWeixin();
        });
      }, 1800);
    }
  }

  function runWeixin(button, operation) {
    if (wxBusy) return;
    wxBusy = true;
    void action(button, wxStatus, async () => {
      paintWeixin();
      try { return await operation(); }
      finally { wxBusy = false; paintWeixin(); }
    });
  }

  serviceForm.addEventListener('change', event => {
    if (event.target === servicesSelect) fillService();
  });
  serviceForm.addEventListener('submit', event => {
    event.preventDefault();
    const data = formData(serviceForm);
    void action(event.submitter, serviceStatus, async () => {
      const baseUrl = String(data.get('base_url')).trim();
      const protocol = data.get('protocol');
      const selected = data.get('service_id');
      const quick = String(data.get('quick_model')).trim();
      const keyInput = serviceForm.elements.namedItem('api_key');
      const result = await write(WB + '/save_named_model_service', {
        command_key: newCommandKey(), service_id: selected || null, config: {
          display_name: String(data.get('display_name')).trim(), base_url: baseUrl, protocol,
          provider_type: PROTOCOLS[protocol][1], deployment: baseUrl.toLowerCase().startsWith('https://') ? 'USER_CONFIGURED_REMOTE' : 'USER_CONFIGURED_LOCAL',
          quick_model: quick, deep_model: String(data.get('deep_model')).trim() || quick,
          enabled: data.has('enabled'), api_key: keyInput.value, clear_api_key: data.has('clear_api_key'),
        },
      }).finally(() => { keyInput.value = ''; });
      if (result?.status !== 'SAVED' || !result.service?.service_id) throw new Error('模型连接保存未确认');
      await loadServices(result.service.service_id);
      await context.refreshHeader().catch(() => {});
      return '模型连接已保存并读回';
    });
  });

  routingForm.addEventListener('change', event => {
    if (event.target.name !== 'mode') return;
    const single = event.target.value === 'single';
    routingFields.querySelector('[data-role-bindings]').hidden = single;
    routingFields.querySelector('[data-single-mode]').hidden = !single;
  });
  routingForm.addEventListener('input', () => { readback.textContent = '有未保存修改'; });
  routingForm.addEventListener('submit', event => {
    event.preventDefault();
    if (routingSaving || !routing) return;
    const data = formData(routingForm);
    void action(event.submitter, routingStatus, async () => {
      const readModel = value => value !== '' && value != null ? routing.models[Number(value)] : null;
      const roles = { ...routing.role_model_bindings };
      for (const key of data.get('mode') === 'per_role' ? Object.keys(modelRoles) : []) {
        const select = routingForm.elements.namedItem('role_' + key);
        const model = readModel(select.value);
        if (model?.enabled) roles[key] = modelRef(model);
        else if (!select.selectedOptions[0]?.disabled) delete roles[key];
      }
      const fallbackModels = [...routingForm.querySelectorAll('select[name="fallback"]')].map((select, index) =>
        readModel(select.value) || (select.selectedOptions[0]?.disabled ? routing.fallback_models[index] : null)).filter(Boolean);
      const fallback = [...new Map(fallbackModels.map(model => [modelIdentity(model), model])).values()].map(modelRef);
      const primary = readModel(data.get('primary'));
      const patch = { model_routing_mode: data.get('mode'), role_model_bindings: roles, fallback_models: fallback };
      if (primary?.enabled) patch.primary_model = modelRef(primary);
      const controls = [...routingForm.querySelectorAll('input, select, textarea, button')].filter(control => !control.disabled);
      routingSaving = true;
      for (const control of controls) control.disabled = true;
      try {
        paintRouting(await context.saveRouting(patch));
        return '路由已生效并读回';
      } catch (error) {
        paintRouting(context.routing);
        readback.textContent = '路由保存未确认';
        throw error;
      } finally {
        routingSaving = false;
        for (const control of controls) {
          if (control !== routingSubmit) control.disabled = false;
        }
      }
    });
  });

  host.addEventListener('submit', event => {
    const form = event.target;
    if (!form.matches('[data-probe], [data-weixin-notify], [data-verify]')) return;
    event.preventDefault();
    const fields = formData(form);
    if (form.matches('[data-probe]')) void action(event.submitter, probeStatus, async () => {
      const trace = host.querySelector('[data-trace]');
      trace.innerHTML = '';
      if (!pool?.source_order || order.join() !== pool.source_order.join()) throw new Error('请先保存行情源优先级');
      const response = await write(POOL, { symbol: String(fields.get('symbol')).trim().toUpperCase(), allow_network: fields.has('allow_network') },
        { timeoutMs: 60000 });
      const result = response?.test;
      if (!Array.isArray(result?.failover_trace)) throw new Error('未返回故障转移记录');
      trace.innerHTML = table(['数据源', '结果', '诊断'], result.failover_trace.map(row =>
        [known(row.source), known(row.status), known(row.error_type || row.http_status)]));
      return result.ok === true
        ? `${result.symbol} · ${result.source} · ${result.price == null ? '价格未知' : '参考价 ' + String(result.price)} · ${result.freshness?.freshness_status || '时效未知'}`
        : result.error_code || '未取得有效参考价';
    });
    if (form === wxForm) runWeixin(event.submitter, async () => {
      const enabled = fields.has('notifications_enabled');
      const data = await manageWeixin('enable', { notifications_enabled: enabled });
      if (!data.bound || data.notifications_enabled !== enabled) throw new Error('微信通知设置未读回');
      return `微信通知已${boolLabel(enabled)}`;
    });
    if (form.matches('[data-verify]') && qr?.session_id) runWeixin(event.submitter, async () => {
      await requestQr('qr-verify', { session_id: qr.session_id, code: fields.get('code') });
    });
  });

  host.addEventListener('click', event => {
    const button = event.target.closest('button');
    if (!button) return;
    const data = button.dataset;
    if (data.settingsTab) {
      showTab(data.settingsTab);
      const hash = data.settingsTab === 'models' ? '#/settings' : '#/settings/' + data.settingsTab;
      if (window.location.hash !== hash) window.history?.replaceState(null, '', hash);
    }
    if (data.move && order && !poolSaving) {
      const i = Number(data.index);
      const next = i + Number(data.move);
      [order[i], order[next]] = [order[next], order[i]];
      paintPool();
      poolHost.querySelector(`[data-index="${next}"][data-move="${data.move}"]:not(:disabled)`)?.focus();
    }
    if (button === savePool && !poolSaving) void action(button, poolStatus, async () => {
      poolSaving = true;
      try {
        const expected = [...order];
        await write(POOL, { source_order: expected });
        await loadPool();
        if (expected.join() !== order.join()) throw new Error('数据源优先级读回不一致');
        await context.refreshHeader().catch(() => {});
        return '行情优先级已读回';
      } finally {
        poolSaving = false;
        queueMicrotask(paintPool);
      }
    });
    if (data.wx) runWeixin(button, async () => {
      const name = data.wx;
      if (name === 'disable' && !window.confirm('解除当前模拟沙盒的个人微信连接？')) return;
      if (name === 'test-notification' && !window.confirm('发送一条真实微信测试通知？')) return;
      if (name === 'qr-start') {
        if (wx?.account_changed) await manageWeixin('enable', { notifications_enabled: false });
        await requestQr(name);
        return;
      }
      if (name === 'qr-cancel' && qr?.session_id) { await requestQr(name, { session_id: qr.session_id }); return; }
      const result = await manageWeixin(name, name === 'enable' ? { notifications_enabled: false } : {});
      if (name === 'status' && settingsTab === 'weixin') void loadDeliveryDiagnostics();
      if (name === 'disable') {
        qrVersion++;
        clearTimeout(qrTimer);
        qr = null;
        paintQr();
      }
      if (name === 'test-notification') {
        if (result.test_notification !== 'QUEUED') throw new Error('测试通知未确认入队');
        return '测试通知已入队，请在微信确认收件';
      }
      return '';
    });
  });

  paintPool();
  paintWeixin();
  void loadServices().catch(error => { serviceStatus.textContent = errorText(error); });
  const unsubscribeRouting = context.subscribeRouting(data => {
    if (!routingSaving) paintRouting(data);
  });
  void loadPool().catch(error => { poolStatus.textContent = errorText(error); });
  void manageWeixin('status').catch(error => { wxStatus.textContent = errorText(error); });
  followSettingsHash();
  if (!settingsTab) showTab('models');
  window.addEventListener('hashchange', followSettingsHash);
  return () => {
    active = false;
    unsubscribeRouting();
    browser.removeEventListener('hashchange', followSettingsHash);
    clearTimeout(qrTimer);
    clearTimeout(pairingTimer);
  };
}
