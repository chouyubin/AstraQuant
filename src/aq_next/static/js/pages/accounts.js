/* Account navigation never sends trading instructions or provider credentials. */
(function () {
  'use strict';
  function validTarget(value) {
    if (typeof value !== 'string') return false;
    try {
      const u = new URL(value);
      return u.protocol === 'http:' && u.hostname === '127.0.0.1' && Boolean(u.port)
        && !u.username && !u.password && !u.hash && !u.search && u.pathname === '/';
    } catch (_) { return false; }
  }
  function normalizeCash(value) {
    if (typeof value !== 'string' || !/^[0-9]+(?:\.[0-9]{1,2})?$/.test(value.trim())) return null;
    const parts = value.trim().split('.');
    const whole = parts[0].replace(/^0+(?=[0-9])/, '');
    const fraction = (parts[1] || '').padEnd(2, '0');
    if (whole.length > 18 || (whole === '0' && fraction === '00')) return null;
    return whole + '.' + fraction;
  }
  function normalizeName(value) {
    if (typeof value !== 'string') return null;
    const name = value.trim().normalize('NFC');
    return name && Array.from(name).length <= 100 && !/[\p{Cc}\p{Cs}]/u.test(name) ? name : null;
  }
  function validCreationPending(value) {
    return Boolean(value && typeof value === 'object' && !Array.isArray(value)
      && normalizeName(value.name) !== null && normalizeCash(value.initial_cash) !== null
      && typeof value.command_key === 'string' && value.command_key.length > 0
      && value.command_key.length <= 256 && !/\p{Cs}/u.test(value.command_key));
  }
  function createdAccountMatches(result, command) {
    const account = result && result.account;
    return Boolean(account && typeof account === 'object' && !Array.isArray(account)
      && typeof account.account_id === 'string' && /^paper-account-[0-9a-f]{32}$/.test(account.account_id)
      && account.name === normalizeName(command.name) && account.initial_cash === command.initial_cash
      && typeof account.profile_name === 'string' && /^profile-[0-9a-f]{32}$/.test(account.profile_name)
      && ['ACTIVE', 'ARCHIVED'].includes(account.status));
  }
  const ACCOUNT_ERROR_LABELS = {
    ACCOUNT_CATALOG_PATH_UNTRUSTED: '账户目录路径或访问权限不可用',
    ACCOUNT_CATALOG_ROOT_NOT_INDEPENDENT: '账户目录需要使用独立的数据目录',
    ACCOUNT_CATALOG_LEASE_UNAVAILABLE: '账户目录当前被占用或无法读取',
    ACCOUNT_CATALOG_METADATA_UNREADABLE: '账户目录索引无法读取',
    ACCOUNT_CATALOG_METADATA_INVALID: '账户目录索引无法验证',
    ACCOUNT_CATALOG_METADATA_UNTRUSTED: '账户目录索引的文件属性无法验证',
    ACCOUNT_CATALOG_METADATA_MISSING: '账户登记信息缺失',
    ACCOUNT_CATALOG_PROFILE_MISSING: '账户资料目录缺失',
    ACCOUNT_CATALOG_PROFILE_READ_FAILED: '账户资料目录无法读取',
    ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND: '找不到所选账户',
    ACCOUNT_CATALOG_ACCOUNT_ID_INVALID: '账户标识无效',
    ACCOUNT_CATALOG_CREATION_PENDING: '账户创建结果仍在确认中',
    ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT: '本次创建请求与待确认请求内容不一致',
    ACCOUNT_CATALOG_INITIALIZATION_RECEIPT_INVALID: '账户创建回执无法验证',
    ACCOUNT_DIRECTORY_NOT_BOUND: '账户目录服务尚未连接',
    ACCOUNT_LIFECYCLE_UNAVAILABLE: '账户归档服务暂不可用',
    ACCOUNT_PROFILE_IN_USE: '账户正在运行或被另一个窗口占用',
    ACCOUNT_HOST_UNAVAILABLE: '账户后台未运行或暂不可用',
    HOST_IDENTITY_UNVERIFIED: '账户后台身份无法验证',
    ACCOUNT_PROFILE_BINDING_CHANGED: '账户资料绑定发生变化，请刷新账户列表',
    ACCOUNT_COMPARISON_BUSY: '账户正在进行其他操作，请稍后刷新',
    ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE: '原账户宿主快照暂不可读',
    ACCOUNT_COMPARISON_SNAPSHOT_INVALID: '原账户宿主快照无法验证',
    ACCOUNT_ARCHIVED: '账户已归档，请先解除归档',
    ACCOUNT_OPEN_UNAVAILABLE: '账户后台未能启动',
    ACCOUNT_ID_MISMATCH: '服务返回的账户身份与当前选择不一致',
    ACCOUNT_RESULT_INVALID: '服务返回内容无法验证',
    ACCOUNT_LIFECYCLE_RESULT_UNCONFIRMED: '返回的账户状态未达到本次操作目标，结果尚未确认',
    ACCOUNT_LIST_INVALID: '服务未返回可验证的账户列表',
    ACCOUNT_REQUEST_TIMEOUT: '本地账户服务响应超时；写入结果尚未确认，可使用原请求重试',
  };
  function accountErrorText(error) {
    const raw = typeof error?.message === 'string' ? error.message : String(error ?? '');
    const code = /^[A-Z][A-Z0-9_]{2,100}$/.test(raw) ? raw : null;
    if (code) return `${ACCOUNT_ERROR_LABELS[code] || '服务暂时无法完成请求'}（诊断码：${code}）`;
    if (/^(Failed to fetch|NetworkError when attempting to fetch resource\.?|Load failed)$/i.test(raw)) {
      return '本地账户服务暂时不可用，请确认服务仍在运行后刷新。';
    }
    return raw ? raw.slice(0, 180) : '服务暂时无法完成请求';
  }
  function statusLabel(result, accountId) {
    if (!result || result.account_id !== accountId) return '状态无法确认';
    const labels = {RUNNING: '后台已连接', STARTING: '启动中', OFFLINE: '未运行',
      ARCHIVED: '已归档', FAILED: '状态无法确认'};
    const label = labels[result.status] || '状态无法确认';
    const reason = typeof result.reason_code === 'string' && /^[A-Z][A-Z0-9_]{2,100}$/.test(result.reason_code)
      ? '：' + accountErrorText({message: result.reason_code}) : '';
    return label + reason;
  }
  function comparisonReasonLabel(reason) {
    const labels = {
      ACCOUNT_SNAPSHOT_IDENTITY_MISMATCH: '账户快照身份不匹配',
      ACCOUNT_HOST_UNAVAILABLE: '宿主未运行或不可用',
      HOST_IDENTITY_UNVERIFIED: '宿主身份无法验证',
      COMPARISON_ROW_IDENTITY_MISMATCH: '比较行身份不匹配',
      COMPARISON_DATA_NOT_PROVIDED: '服务未提供比较数据',
      ACCOUNT_COMPARISON_BUSY: '账户正在进行其他操作；稍后刷新',
      ACCOUNT_COMPARISON_ENDPOINT_UNAVAILABLE: '原宿主快照暂不可读',
      ACCOUNT_COMPARISON_SNAPSHOT_INVALID: '原宿主快照格式无法验证',
      ACCOUNT_PROFILE_BINDING_CHANGED: 'Catalog账户绑定发生变化',
      CATALOG_FIELD_UNAVAILABLE: 'Catalog字段不可用',
      LEDGER_CASH_NOT_PROVIDED: '原账本DTO未提供现金字段',
      PORTFOLIO_INCOMPLETE: '行情缺失或估值不完整',
      PORTFOLIO_SCHEMA_UNSUPPORTED: '原估值DTO版本未知',
      PORTFOLIO_VALUE_UNAVAILABLE: '原估值DTO未提供净值',
      PORTFOLIO_VALUE_NOT_PROVIDED: '原估值DTO未提供净值',
      TOTAL_PNL_NOT_PROVIDED: '原DTO未提供总收益字段',
      UNREALIZED_PNL_NOT_PROVIDED: '原估值DTO未提供未实现盈亏',
      DRAWDOWN_NOT_PROVIDED: '原DTO未提供回撤字段',
      COMMON_VALUATION_TIME_NOT_PROVIDED: '原DTO未提供统一计价时点',
      MARK_PROVENANCE_NOT_PROVIDED: '原行情DTO未提供来源或时间',
      DAILY_NAV_HISTORY_NOT_PRESENT: '尚无持久化NAV记录',
      DAILY_NAV_HISTORY_UNAVAILABLE: '持久化NAV读取失败',
      NAV_HISTORY_NOT_PROVIDED: '原持久化DTO未提供NAV记录',
      NAV_HISTORY_INCOMPLETE: '最近NAV记录不完整',
      NAV_VALUE_NOT_PROVIDED: '最近NAV记录未提供可用数值',
      NAV_HISTORY_METADATA_NOT_PROVIDED: '原NAV记录未提供来源或时间',
      HIGH_WATER_MARK_NOT_PROVIDED: '原持久化DTO未提供高水位锚',
      STRATEGY_VERSION_NOT_PROVIDED: '原DTO未提供策略版本',
      RUNTIME_STATUS_NOT_PROVIDED: '原DTO未提供运行状态',
      SCHEDULER_STATE_NOT_PROVIDED: '原DTO未提供调度状态',
      SCHEDULER_DETAIL_NOT_PROVIDED: '原DTO未提供调度时间或结果',
      SCHEDULER_STATUS_UNAVAILABLE: '调度状态读取失败',
      COMPARISON_DEADLINE_EXCEEDED: '读取超时；其他账户仍独立显示',
      COMPARISON_SNAPSHOT_REQUEST_DEADLINE_EXCEEDED: '宿主快照读取超时；其他账户仍独立显示',
    };
    return labels[reason] || '原DTO字段缺失或版本不兼容';
  }
  function comparisonRowFor(accountId, payload) {
    if (typeof accountId !== 'string' || !payload || payload.schema !== 'AQN-ACCOUNT-COMPARISON/1'
        || !Array.isArray(payload.rows)) {
      return {account_id:accountId, status:'UNAVAILABLE', host_status:'FAILED',
        identity_verified:false, reason_code:'COMPARISON_DATA_NOT_PROVIDED', values:{}, field_reasons:{}};
    }
    const matches = payload.rows.filter(row => row && row.account_id === accountId);
    if (matches.length !== 1) {
      return {account_id:accountId, status:'UNAVAILABLE', host_status:'FAILED',
        identity_verified:false, reason_code:'COMPARISON_ROW_IDENTITY_MISMATCH', values:{}, field_reasons:{}};
    }
    return matches[0];
  }
  function comparisonCell(row, field, catalogValue) {
    if (field === 'initial_cash') {
      return typeof catalogValue === 'string' && /^[0-9]{1,18}\.[0-9]{2}$/.test(catalogValue)
        ? {text:catalogValue, reason:null}
        : {text:'未知（Catalog字段不可用）', reason:'CATALOG_FIELD_UNAVAILABLE'};
    }
    if (!row || row.identity_verified !== true) {
      const reason = row && typeof row.reason_code === 'string'
        ? row.reason_code : 'HOST_IDENTITY_UNVERIFIED';
      return {text:'未知（' + comparisonReasonLabel(reason) + '）', reason};
    }
    const value = row.values && row.values[field];
    if (value == null && row.values && row.values.scheduler_status === 'AVAILABLE') {
      if (field === 'scheduler_next_run_at') return {text:'暂无下一任务', reason:null};
      if (field === 'scheduler_last_run_at') return {text:'尚无运行记录', reason:null};
      if (field === 'scheduler_last_outcome_status') return {text:'暂无结果', reason:null};
    }
    const maxLength = field === 'valuation_provenance' || field === 'history_reference' ? 2048 : 128;
    if (typeof value === 'string' && value.length > 0 && value.length <= maxLength) {
      return {text:value, reason:null};
    }
    const reason = row.field_reasons && typeof row.field_reasons[field] === 'string'
      ? row.field_reasons[field] : 'COMPARISON_DATA_NOT_PROVIDED';
    return {text:'未知（' + comparisonReasonLabel(reason) + '）', reason};
  }
  function creationCommand(previous, name, cash, newKey) {
    if (previous && previous.name === name && previous.initial_cash === cash
        && typeof previous.command_key === 'string' && previous.command_key) return previous;
    return {name: name, initial_cash: cash, command_key: newKey()};
  }
  function lifecycleCommand(previous, accountId, action, newKey) {
    if (previous && previous.account_id === accountId && previous.action === action
        && typeof previous.command_key === 'string' && previous.command_key) return previous;
    return {account_id: accountId, action: action, command_key: newKey()};
  }
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
      validTarget, creationCommand, lifecycleCommand, normalizeCash, normalizeName, createdAccountMatches, statusLabel, accountErrorText,
      comparisonReasonLabel, comparisonRowFor, comparisonCell,
    };
  }
  if (typeof document === 'undefined') return;
  const notice = document.getElementById('accounts-notice');
  const list = document.getElementById('accounts-list');
  const comparisonList = document.getElementById('accounts-comparison-list');
  const comparisonEmpty = document.getElementById('accounts-comparison-empty');
  const createButton = document.getElementById('account-create');
  const storageKey = 'aqn-account-create-pending-v1';
  const lifecycleStorageKey = 'aqn-account-lifecycle-pending-v1';
  let refreshSequence = 0;
  const accountOperations = new Set();
  const lifecycleButtons = new Map();
  let pending = null;
  let pendingReadFailed = false;
  try { pending = JSON.parse(sessionStorage.getItem(storageKey)); } catch (_) { pendingReadFailed = true; }
  const pendingCreationInvalid = () => pendingReadFailed || (pending !== null && !validCreationPending(pending));
  const invalidCreationNotice = '保存的创建重试标识无法验证，本次未提交。请保留当前页面并检查原账户创建结果。';
  let pendingLifecycle = {};
  try {
    const storedLifecycle = JSON.parse(sessionStorage.getItem(lifecycleStorageKey));
    if (storedLifecycle && typeof storedLifecycle === 'object' && !Array.isArray(storedLifecycle)) {
      pendingLifecycle = storedLifecycle;
    }
  } catch (_) {}
  if (validCreationPending(pending)) {
    document.getElementById('account-name').value = pending.name;
    document.getElementById('account-cash').value = pending.initial_cash;
  }
  function tell(text) { notice.textContent = text; }
  const chatForm = document.getElementById('accounts-comparison-chat-form');
  const chatMessage = document.getElementById('accounts-comparison-chat-message');
  const chatSend = document.getElementById('accounts-comparison-chat-send');
  const chatSelection = document.getElementById('accounts-comparison-chat-selection');
  const chatStatus = document.getElementById('accounts-comparison-chat-status');
  const chatResult = document.getElementById('accounts-comparison-chat-result');
  const chatPendingView = document.getElementById('accounts-comparison-chat-pending');
  const chatClear = document.getElementById('accounts-comparison-chat-clear');
  const chatEnabled = [chatForm,chatMessage,chatSend,chatSelection,chatStatus,chatResult,chatPendingView,chatClear].every(Boolean);
  const chatStorageKey = 'aqn-account-comparison-pending-v1';
  const selectedChatAccounts = new Set();
  const chatChoices = new Set();
  let chatDirectory = new Map(), chatDirectoryReady = false, chatEpoch = 0, chatSequence = 0;
  let chatRequest = null, chatAlive = true, chatStored = false, chatStorageInvalid = false;
  let chatPending = [];
  function validChatCommand(command) {
    return command && typeof command === 'object' && !Array.isArray(command)
      && Object.keys(command).sort().join(',') === 'account_ids,command_key,message'
      && typeof command.command_key === 'string' && command.command_key.length > 0 && command.command_key.length <= 256
      && typeof command.message === 'string' && command.message.trim() && Array.from(command.message).length <= 2000
      && Array.isArray(command.account_ids) && command.account_ids.length >= 2 && command.account_ids.length <= 8
      && command.account_ids.every(id => typeof id === 'string' && /^paper-account-[0-9a-f]{32}$/.test(id))
      && new Set(command.account_ids).size === command.account_ids.length;
  }
  function validChatPending(entry) {
    return entry && entry.schema === 'AQN-ACCOUNT-COMPARISON-PENDING/1' && validChatCommand(entry.command)
      && Array.isArray(entry.bindings) && entry.bindings.length === entry.command.account_ids.length
      && entry.bindings.every((binding,index) => binding && binding.account_id === entry.command.account_ids[index]
        && typeof binding.profile_name === 'string' && /^profile-[0-9a-f]{32}$/.test(binding.profile_name));
  }
  if (chatEnabled) {
    try {
      const raw = sessionStorage.getItem(chatStorageKey);
      if (raw !== null) {
        if (raw.length > 100000) throw new Error();
        const stored = JSON.parse(raw);
        if (!Array.isArray(stored) || stored.length > 16 || !stored.every(validChatPending)
          || new Set(stored.map(entry => entry.command.command_key)).size !== stored.length) throw new Error();
        chatPending = stored.map(entry => ({schema:entry.schema,command:{...entry.command,account_ids:[...entry.command.account_ids]},
          bindings:entry.bindings.map(binding=>({...binding})),phase:'UNKNOWN'}));
        chatStored = true;
      }
    } catch (_) { chatStorageInvalid = true; }
  }
  function persistChatPending() {
    try {
      const raw = JSON.stringify(chatPending.map(({schema,command,bindings})=>({schema,command,bindings})));
      sessionStorage.setItem(chatStorageKey,raw);
      chatStored = sessionStorage.getItem(chatStorageKey) === raw;
    } catch (_) { chatStored = false; }
  }
  function chatNode(tag,value) { const element=document.createElement(tag);element.textContent=value;return element; }
  const historyLoad=document.getElementById('accounts-comparison-history-load');
  const historyNext=document.getElementById('accounts-comparison-history-next');
  const historyStatus=document.getElementById('accounts-comparison-history-status');
  const historyItems=document.getElementById('accounts-comparison-history-items');
  const historyEnabled=[historyLoad,historyNext,historyStatus,historyItems].every(Boolean);
  let historyGeneration=0, historyRequest=null, historyPage=null, historyWorkbenchIdentity;
  const historyAccountId=value=>typeof value==='string' && /^paper-account-[0-9a-f]{32}$/.test(value);
  function historyControls() {
    if (!historyEnabled) return;
    historyLoad.disabled=!chatAlive || Boolean(historyRequest);
    historyNext.disabled=!chatAlive || Boolean(historyRequest) || !historyPage?.next_cursor;
  }
  function invalidateHistory(message) {
    if (!historyEnabled) return;
    historyGeneration+=1;historyRequest?.controller.abort();historyRequest=null;historyPage=null;
    historyItems.replaceChildren();historyStatus.textContent=message;historyControls();
  }
  function historyIdentity(body) {
    const a=body?.account;
    if (body?.status!=='MANAGED' || !historyAccountId(a?.account_id)
        || typeof a.profile_name!=='string' || !/^profile-[0-9a-f]{32}$/.test(a.profile_name)
        || (historyWorkbenchIdentity && historyWorkbenchIdentity!==a.account_id)) throw new Error('ACCOUNT_COMPARISON_HISTORY_IDENTITY_UNKNOWN');
    return `${a.account_id}/${a.profile_name}`;
  }
  function validHistoryItem(item,through) {
    const statuses=['completed','pending','failed','blocked','unverified'];
    if (!item || !Number.isSafeInteger(item.sequence) || item.sequence<=0 || item.sequence>through
        || !(item.command_ref===null || typeof item.command_ref==='string' && /^COMPARE-[0-9a-f]{64}$/.test(item.command_ref))
        || !(item.question===null || typeof item.question==='string' && Array.from(item.question).length<=2000)
        || !(item.account_ids===null || Array.isArray(item.account_ids) && item.account_ids.length>=2 && item.account_ids.length<=8
          && item.account_ids.every(id=>typeof id==='string' && /^[A-Za-z0-9_.@-]{1,128}$/.test(id)) && new Set(item.account_ids).size===item.account_ids.length)
        || !(item.created_at===null || typeof item.created_at==='string' && item.created_at.length<=128)
        || !statuses.includes(item.status) || !(item.recorded_status===null || ['RUNNING','COMPLETED','FAILED','NOT_READY'].includes(item.recorded_status))
        || !(item.reason===undefined || item.reason===null || typeof item.reason==='string' && item.reason.length<=512)) return false;
    if (item.status==='unverified' && item.answer!==null) return false;
    if (item.answer!==null && (!item.answer || typeof item.answer.reply!=='string' || Array.from(item.answer.reply).length>4000
        || !Array.isArray(item.answer.limitations) || item.answer.limitations.length>8
        || !item.answer.limitations.every(value=>typeof value==='string' && value.trim() && Array.from(value).length<=256))) return false;
    return item.status!=='completed' || Boolean(item.question && item.account_ids && item.command_ref && item.answer?.reply.trim());
  }
  function validateHistoryPage(body,accountId,previous) {
    if (!body || body.schema!=='AQN-ACCOUNT-COMPARISON-HISTORY/1' || body.account_id!==accountId
        || body.read_only!==true || body.execution_authority!==false || body.scope!=='BOUNDED_SAVED_COMPARISON_TURNS'
        || body.history_complete!==false || !['AVAILABLE','UNAVAILABLE'].includes(body.status)
        || !(body.reason===null || typeof body.reason==='string' && body.reason.length<=512)
        || body.scan_limit!==200 || !Number.isSafeInteger(body.scanned_count) || body.scanned_count<0 || body.scanned_count>200
        || !(body.status==='UNAVAILABLE' && body.through_sequence===null || Number.isSafeInteger(body.through_sequence) && body.through_sequence>=0)
        || !(body.status==='UNAVAILABLE' && body.messages_through_sequence===null || Number.isSafeInteger(body.messages_through_sequence) && body.messages_through_sequence>=0)
        || !(body.next_cursor===null || typeof body.next_cursor==='string' && body.next_cursor.length>0 && body.next_cursor.length<=16384)
        || !Array.isArray(body.items) || body.items.length>20 || body.items.length>body.scanned_count
        || !body.items.every(item=>validHistoryItem(item,body.through_sequence))) throw new Error('ACCOUNT_COMPARISON_HISTORY_RESULT_UNVERIFIED');
    if (body.status==='UNAVAILABLE' && (body.items.length || body.next_cursor!==null)) throw new Error('ACCOUNT_COMPARISON_HISTORY_RESULT_UNVERIFIED');
    let last=previous?.last_sequence ?? body.through_sequence+1;
    for (const item of body.items) {if (item.sequence>=last) throw new Error('ACCOUNT_COMPARISON_HISTORY_RESULT_UNVERIFIED');last=item.sequence;}
    if (previous && body.status==='AVAILABLE' && (body.through_sequence!==previous.through_sequence || body.messages_through_sequence!==previous.messages_through_sequence
        || body.next_cursor===previous.next_cursor)) throw new Error('ACCOUNT_COMPARISON_HISTORY_RESULT_UNVERIFIED');
    return last;
  }
  function renderHistoryPage(body) {
    historyItems.replaceChildren();
    const labels={completed:'原回答已保存',pending:'原记录仍在处理，未证明完成',failed:'原记录失败',blocked:'原记录被阻止',unverified:'原记录无法核验'};
    for (const item of body.items) {
      const card=chatNode('details','');card.appendChild(chatNode('summary',`记录 ${item.sequence} · ${labels[item.status]} · ${item.created_at || '原记录时间未知'}`));
      card.appendChild(chatNode('p',item.command_ref ? `原请求引用：${item.command_ref}` : '原请求引用无法核验。'));
      card.appendChild(chatNode('p',item.account_ids ? `原比较账户（原顺序）：${item.account_ids.join('、')}` : '原比较账户无法核验，未猜测身份。'));
      card.appendChild(chatNode('pre',item.question===null ? '原问题无法核验，未展示内容。' : item.question));
      if (item.answer) {card.appendChild(chatNode('pre',item.answer.reply || '原记录未提供回答正文。'));
        for (const limitation of item.answer.limitations) card.appendChild(chatNode('p',limitation));}
      else card.appendChild(chatNode('p','没有可核对的原回答；这不表示请求未执行，也不会自动重发问题。'));
      if (item.reason) card.appendChild(chatNode('p',`原原因：${item.reason}`));
      historyItems.appendChild(card);
    }
    if (!body.items.length) historyItems.appendChild(chatNode('p','本页未读到可展示记录；不代表没有历史或其他未知请求。'));
    historyStatus.textContent=(body.status==='UNAVAILABLE' ? `历史暂不可用（${body.reason || '原因未知'}）。` : `本页 ${body.items.length} 条；扫描 ${body.scanned_count} 条原记录。`)
      + (body.next_cursor ? '仍有后续范围，请明确点击继续读取。' : '本次有界读取没有后续游标，不代表完整历史或所有请求均已查明。')
      + ' 原回答仅供回看，不表示当前状态或执行许可。';
  }
  async function loadComparisonHistory(next=false) {
    if (!historyEnabled || !chatAlive || historyRequest || next && !historyPage?.next_cursor) return;
    const previous=next ? historyPage : null;
    if (!next) invalidateHistory('正在核对当前窗口账户并读取已保存问答…');
    const generation=historyGeneration, controller=new AbortController(), operation={controller};historyRequest=operation;historyControls();
    const current=()=>chatAlive && historyGeneration===generation && historyRequest===operation;
    historyStatus.textContent='正在只读查询原记录；不会重新提问或调用模型。';
    try {
      const identity=historyIdentity(await api('/api/accounts/current',undefined,controller.signal));
      if (!current()) return;
      if (previous && previous.identity!==identity) throw new Error('ACCOUNT_COMPARISON_HISTORY_IDENTITY_CHANGED');
      const accountId=identity.split('/')[0];
      const body=await api('/api/workbench/account_comparison_chat_history',{limit:20,...(previous?{cursor:previous.next_cursor}:{})},controller.signal);
      if (!current()) return;
      const last_sequence=validateHistoryPage(body,accountId,previous);
      const after=historyIdentity(await api('/api/accounts/current',undefined,controller.signal));
      if (!current()) return;
      if (identity!==after) throw new Error('ACCOUNT_COMPARISON_HISTORY_IDENTITY_CHANGED');
      historyPage={identity,next_cursor:body.next_cursor,through_sequence:body.through_sequence,messages_through_sequence:body.messages_through_sequence,last_sequence};
      renderHistoryPage(body);
    } catch (error) {
      if (!current()) return;
      historyPage=null;historyItems.replaceChildren();
      const code=typeof error?.message==='string' && /^[A-Z][A-Z0-9_]{2,120}$/.test(error.message)?error.message:'ACCOUNT_COMPARISON_HISTORY_UNAVAILABLE';
      historyStatus.textContent=`本次历史无法确认（${code}）；未重发问题。请明确点击“读取 / 重新发现历史”重新查询，旧游标不会自动重试。`;
    } finally {if (current()) {historyRequest=null;historyControls();}}
  }
  if (historyEnabled) {
    historyLoad.addEventListener('click',()=>loadComparisonHistory());
    historyNext.addEventListener('click',()=>loadComparisonHistory(true));
    window.addEventListener?.('offline',()=>invalidateHistory('连接已断开；历史账户身份需重新确认，请恢复后手动读取。'));
    window.addEventListener?.('focus',()=>invalidateHistory('窗口已重新聚焦；请手动读取历史以重新确认当前账户。'));
    window.addEventListener?.('aqn:workbench',event=>{
      const {state,error}=event.detail || {};
      const identity=state?.account_setup?.account?.account_id ?? state?.runtime?.ledger?.account_id ?? state?.profile_restore?.account_id ?? null;
      const next=historyAccountId(identity) ? identity : null;
      if (error || !state || next!==historyWorkbenchIdentity) invalidateHistory('账户上下文已变化或无法确认，旧历史已清除；请手动重新读取。');
      historyWorkbenchIdentity=next;
    });
    historyControls();
  }
  function chatBindingMatches(entry) {
    return chatDirectoryReady && entry.bindings.every(binding => chatDirectory.get(binding.account_id)?.profile_name === binding.profile_name);
  }
  function renderChatControls() {
    if (!chatEnabled || !chatAlive) return;
    const ids = [...selectedChatAccounts];
    const available = ids.every(id=>chatDirectory.has(id));
    chatSelection.textContent = `已选择 ${ids.length} 个账户（按选择顺序）：` + (ids.map(id=>chatDirectory.get(id)?.name || `${id}（当前目录不可确认）`).join('、') || '无')
      + (available ? '' : '。请重新读取目录或清空选择；不会用其他账户替代。');
    chatSend.disabled = Boolean(chatRequest) || !chatDirectoryReady || chatStorageInvalid || !available || ids.length < 2 || ids.length > 8
      || !chatMessage.value.trim() || Array.from(chatMessage.value).length > 2000 || chatPending.length >= 16;
    chatPendingView.replaceChildren();
    if (chatStorageInvalid) chatPendingView.appendChild(chatNode('p','原比较请求引用无法读取，未覆盖或删除；本次不会发送新请求。'));
    if (!chatPending.length) return;
    chatPendingView.appendChild(chatNode('h4','待核对的原比较问题'));
    chatPendingView.appendChild(chatNode('p','以下原问题及账户顺序保持不变。核对/原样重试会再次提交原命令，服务端可能返回已记录结果或继续处理；不会自动重发，也不是修改账户的操作。'));
    chatPendingView.appendChild(chatNode('p',chatStored ? '原引用仅在当前浏览器会话内辅助恢复；浏览器关闭或应用重启后不保证保留。' : '原引用仅在当前页面内存中；刷新或关闭可能丢失。'));
    for (const entry of chatPending) {
      const details=chatNode('details',''), summary=chatNode('summary',`${entry.phase === 'PENDING' ? '服务端仍在处理' : entry.phase === 'SENDING' ? '请求处理中' : '结果未知'} · ${entry.command.command_key}`);
      details.appendChild(summary);details.appendChild(chatNode('pre',JSON.stringify(entry.command,null,2)));
      if (!chatBindingMatches(entry)) details.appendChild(chatNode('p','原账户登记或资料绑定当前无法确认；未改用其他账户，原请求保留。'));
      const retry=chatNode('button','核对 / 按原请求重试');retry.type='button';retry.className='btn';retry.disabled=Boolean(chatRequest)||!chatBindingMatches(entry);
      retry.addEventListener('click',()=>sendComparisonChat(entry));details.appendChild(retry);chatPendingView.appendChild(details);
    }
  }
  function invalidateChat(message) {
    if (!chatEnabled) return;
    chatEpoch += 1; chatSequence += 1;
    if (chatRequest) { chatRequest.entry.phase='UNKNOWN';chatRequest.controller.abort();chatRequest=null; }
    chatResult.replaceChildren();chatStatus.textContent=message;renderChatControls();
  }
  function updateChatDirectory(accounts) {
    if (!chatEnabled) return;
    const valid=accounts.every(account=>account && typeof account.account_id === 'string' && /^paper-account-[0-9a-f]{32}$/.test(account.account_id)
      && typeof account.name === 'string' && typeof account.profile_name === 'string' && /^profile-[0-9a-f]{32}$/.test(account.profile_name)
      && ['ACTIVE','ARCHIVED'].includes(account.status)) && new Set(accounts.map(account=>account.account_id)).size===accounts.length;
    chatDirectoryReady=valid;chatDirectory=valid?new Map(accounts.map(account=>[account.account_id,account])):new Map();
    if (!valid) chatStatus.textContent='账户登记身份无法确认，比较提问暂不可用；未猜测或替换账户。';
    renderChatControls();
  }
  function appendChatChoice(cell,account) {
    if (!chatEnabled) return;
    const choice=document.createElement('input');choice.type='checkbox';choice.checked=selectedChatAccounts.has(account.account_id);
    choice.disabled=!chatDirectoryReady||!chatDirectory.has(account.account_id);choice.setAttribute?.('aria-label',`比较 ${account.name}`);
    choice.addEventListener('change',()=>{
      if (!chatAlive || !chatDirectoryReady || !chatDirectory.has(account.account_id) || !chatChoices.has(choice)) return;
      if (choice.checked) selectedChatAccounts.add(account.account_id);else selectedChatAccounts.delete(account.account_id);
      invalidateChat('选择已变化；新问题使用当前选择，未完成的原问题及账户顺序保持不变。');
    });
    chatChoices.add(choice);cell.appendChild(choice);
  }
  async function sendComparisonChat(entry) {
    if (!chatEnabled || !chatAlive || chatRequest || !chatPending.includes(entry) || !chatBindingMatches(entry)) return;
    const epoch=chatEpoch, sequence=++chatSequence, controller=new AbortController();
    const operation={entry,controller};chatRequest=operation;entry.phase='SENDING';
    chatResult.replaceChildren();chatStatus.textContent='正在请求所选账户的只读比较；不保证各账户数据同一时点，不会自动重试。';renderChatControls();
    const current=()=>chatAlive && chatRequest===operation && epoch===chatEpoch && sequence===chatSequence && chatBindingMatches(entry);
    try {
      const response=await api('/api/accounts/comparison-chat',entry.command,controller.signal);
      if (!current()) return;
      if (!response || response.schema!=='AQN-ACCOUNT-COMPARISON-CHAT/1' || response.command_key!==entry.command.command_key
          || !Array.isArray(response.account_ids) || JSON.stringify(response.account_ids)!==JSON.stringify(entry.command.account_ids)
          || response.execution_authority!==false || typeof response.reply!=='string' || !Array.isArray(response.limitations)
          || !response.limitations.every(value=>typeof value==='string') || !['completed','pending','failed','blocked'].includes(response.outcome_status)
          || (response.outcome_status==='completed' && !response.reply.trim())) throw new Error('ACCOUNT_COMPARISON_CHAT_RESULT_UNVERIFIED');
      entry.phase=response.outcome_status==='pending'?'PENDING':response.outcome_status.toUpperCase();
      const labels={completed:'已收到比较回答',pending:'原比较请求仍在处理，尚未完成',failed:'原比较请求失败',blocked:'原比较请求被阻止'};
      chatStatus.textContent=labels[response.outcome_status]+'。此结果不改变策略、风控或委托；各账户读取时点可能不同。';
      chatResult.appendChild(chatNode('h4','本次原问题与账户顺序'));
      chatResult.appendChild(chatNode('pre',JSON.stringify(entry.command,null,2)));
      if (response.reply) chatResult.appendChild(chatNode('pre',response.reply));
      else chatResult.appendChild(chatNode('p','服务端未提供回答正文；不能据此认定比较完成。'));
      for (const limitation of response.limitations) chatResult.appendChild(chatNode('p',limitation));
      if (response.outcome_status!=='pending') { chatPending=chatPending.filter(value=>value!==entry);persistChatPending(); }
    } catch (error) {
      if (!current()) return;
      entry.phase='UNKNOWN';
      const code=typeof error?.message==='string' && /^[A-Z][A-Z0-9_]{2,100}$/.test(error.message)?error.message:'ACCOUNT_COMPARISON_CHAT_UNAVAILABLE';
      chatStatus.textContent=`比较结果尚未确认（${code}）；原问题、账户顺序和命令编号已保留，请明确核对或原样重试。`;
    } finally { if (current()) { chatRequest=null;renderChatControls(); } }
  }
  if (chatEnabled) {
    chatMessage.addEventListener('input',()=>invalidateChat('问题草稿已修改；原未完成请求保持原样，不会自动替换或重发。'));
    chatClear.addEventListener('click',()=>{selectedChatAccounts.clear();for (const choice of chatChoices) choice.checked=false;
      invalidateChat('已清空本次选择，原未完成请求仍保留。');});
    chatForm.addEventListener('submit',event=>{
      event.preventDefault();renderChatControls();if (chatSend.disabled) return;
      const account_ids=[...selectedChatAccounts], message=chatMessage.value;
      let entry=chatPending.find(value=>chatBindingMatches(value) && value.command.message===message && JSON.stringify(value.command.account_ids)===JSON.stringify(account_ids));
      if (!entry) {
        entry={schema:'AQN-ACCOUNT-COMPARISON-PENDING/1',command:{command_key:'account-comparison-'+crypto.randomUUID(),message,account_ids},
          bindings:account_ids.map(account_id=>({account_id,profile_name:chatDirectory.get(account_id).profile_name})),phase:'UNKNOWN'};
        if (!validChatPending(entry)) return;chatPending.push(entry);persistChatPending();
      }
      return sendComparisonChat(entry);
    });
    window.addEventListener?.('pagehide',()=>{invalidateChat('页面已离开，原比较请求可能仍在处理中。');chatAlive=false;invalidateHistory('页面已离开，原历史已清除。');});
    window.addEventListener?.('pageshow',()=>{if (chatAlive) return;chatAlive=true;chatDirectoryReady=false;invalidateChat('页面已恢复，请先手动刷新账户目录再继续比较。');invalidateHistory('页面已恢复，请手动重新读取历史；不会重发问题。');});
  }

  function renderComparison(accounts, payload) {
    if (!comparisonList || !comparisonEmpty) return;
    comparisonList.replaceChildren();
    chatChoices.clear();
    for (const account of accounts) {
      const comparison = comparisonRowFor(account.account_id, payload);
      const row = document.createElement('tr');
      const name = document.createElement('td');
      name.textContent = account.name;
      appendChatChoice(name,account);
      row.appendChild(name);
      for (const field of ['initial_cash', 'cash', 'net_asset_estimate', 'total_pnl_estimate',
        'unrealized_pnl_estimate', 'drawdown', 'latest_nav_estimate', 'high_water_mark',
        'history_reference', 'valuation_time', 'valuation_provenance', 'strategy_version']) {
        const cell = document.createElement('td');
        const result = comparisonCell(comparison, field, account.initial_cash);
        cell.textContent = result.text;
        if (result.reason) cell.title = comparisonReasonLabel(result.reason) + ' (' + result.reason + ')';
        row.appendChild(cell);
      }
      const state = document.createElement('td');
      const host = statusLabel({account_id:account.account_id,
        status:comparison.host_status, reason_code:comparison.reason_code}, account.account_id);
      if (comparison.identity_verified === true) {
        const runtime = comparisonCell(comparison, 'runtime_status');
        const schedulerStatus = comparisonCell(comparison, 'scheduler_status');
        const plan = comparisonCell(comparison, 'scheduler_plan_state');
        const process = comparisonCell(comparison, 'scheduler_process_state');
        const nextRun = comparisonCell(comparison, 'scheduler_next_run_at');
        const lastRun = comparisonCell(comparison, 'scheduler_last_run_at');
        const lastOutcome = comparisonCell(comparison, 'scheduler_last_outcome_status');
        const runtimeText = runtime.text === 'OPEN' ? '已打开' : runtime.text;
        const schedulerReadText = schedulerStatus.text === 'AVAILABLE' ? '可读'
          : schedulerStatus.text === 'UNAVAILABLE' ? '不可用' : schedulerStatus.text;
        state.textContent = [host, '应用：' + runtimeText, '调度读取：' + schedulerReadText,
          '计划：' + plan.text, '进程：' + process.text, '下次：' + nextRun.text,
          '最近：' + lastRun.text + ' / ' + lastOutcome.text].join(' / ');
      } else {
        state.textContent = host;
      }
      row.appendChild(state);
      comparisonList.appendChild(row);
    }
    comparisonEmpty.hidden = accounts.length !== 0;
  }
  async function api(path, payload, signal) {
    const controller = new AbortController();
    const abort=()=>controller.abort();
    if (signal?.aborted) controller.abort();else signal?.addEventListener('abort',abort,{once:true});
    const timeout = setTimeout(() => controller.abort(), 20000);
    const options = {cache: 'no-store', signal: controller.signal};
    if (payload !== undefined) {
      options.method = 'POST';
      options.headers = {'Content-Type': 'application/json', 'X-AQN-CSRF': window.__AQN_TOKEN};
      options.body = JSON.stringify(payload);
    }
    try {
      const response = await fetch(path, options);
      const body = await response.json();
      if (!response.ok) throw new Error(typeof body.error === 'string' ? body.error : 'ACCOUNT_REQUEST_FAILED');
      return body;
    } catch (error) {
      if (error?.name === 'AbortError') throw new Error('ACCOUNT_REQUEST_TIMEOUT');
      throw error;
    } finally { clearTimeout(timeout);signal?.removeEventListener('abort',abort); }
  }
  async function refreshStatus(account, cell, archiveButton, sequence = refreshSequence) {
    if (account.status === 'ARCHIVED') {
      cell.textContent = '已归档';
      if (archiveButton) archiveButton.disabled = !pendingLifecycleAction(account.account_id) || accountOperations.has(account.account_id);
      return;
    }
    cell.textContent = '查询中…';
    try {
      const result = await api('/api/accounts/status', {account_id: account.account_id});
      if (sequence !== refreshSequence) return;
      if (result.account_id !== account.account_id) throw new Error('ACCOUNT_ID_MISMATCH');
      cell.textContent = statusLabel(result, account.account_id);
      if (archiveButton) archiveButton.disabled = accountOperations.has(account.account_id)
        || (!pendingLifecycleAction(account.account_id) && result.status !== 'OFFLINE');
    } catch (error) {
      if (sequence !== refreshSequence) return;
      cell.textContent = '状态无法确认：' + accountErrorText(error) + '；可刷新重试';
      if (archiveButton) archiveButton.disabled = !pendingLifecycleAction(account.account_id) || accountOperations.has(account.account_id);
    }
  }
  async function openAccount(account, button, statusCell, lifecycleButton) {
    if (accountOperations.has(account.account_id)) return;
    accountOperations.add(account.account_id);
    const sequence = refreshSequence;
    button.disabled = true;
    if (lifecycleButton) lifecycleButton.disabled = true;
    tell('正在打开 ' + account.name + '…');
    try {
      const result = await api('/api/accounts/open', {account_id: account.account_id});
      if (result.account_id !== account.account_id) throw new Error('ACCOUNT_ID_MISMATCH');
      if (result.status === 'RUNNING' && validTarget(result.url) && result.foreground_requested === true) {
        tell('已请求打开 ' + account.name + ' 的独立窗口；当前账户窗口保持原绑定。若窗口未显示，请查看启动错误。');
      } else if (result.status === 'STARTING') {
        tell('该账户正在启动，尚未确认可连接。稍后可再次点击打开。');
      } else { throw new Error(result.reason_code || 'ACCOUNT_OPEN_UNAVAILABLE'); }
    } catch (error) { tell('打开失败，账户数据保留：' + accountErrorText(error)); }
    finally {
      accountOperations.delete(account.account_id);
      if (sequence === refreshSequence) {
        button.disabled = false;
        await refreshStatus(account, statusCell, lifecycleButton, sequence);
      } else { try { await refresh(); } catch (_) {} }
    }
  }
  function lifecycleKey(accountId, action) { return accountId + ':' + action; }
  function pendingLifecycleAction(accountId) {
    return ['ARCHIVE', 'UNARCHIVE'].find(action => {
      const command = pendingLifecycle[lifecycleKey(accountId, action)];
      return command && command.account_id === accountId && command.action === action
        && typeof command.command_key === 'string' && command.command_key;
    });
  }
  function lifecycleRetryLabel(action) { return action === 'ARCHIVE' ? '重试确认归档' : '重试确认恢复'; }
  async function lifecycleReceiptConfirmed(result, command) {
    if (!Object.prototype.hasOwnProperty.call(result, 'lifecycle_receipt')) return false;
    const receipt = result.lifecycle_receipt;
    if (!receipt || typeof receipt !== 'object' || Array.isArray(receipt)
        || Object.keys(receipt).sort().join(',') !== 'account_id,action,command_sha256,schema,state'
        || receipt.schema !== 'AQN-ACCOUNT-LIFECYCLE-RECEIPT/1'
        || receipt.account_id !== command.account_id || receipt.action !== command.action
        || receipt.state !== 'COMMITTED' || !/^[a-f0-9]{64}$/.test(receipt.command_sha256)
        || typeof globalThis.crypto?.subtle?.digest !== 'function' || typeof TextEncoder !== 'function') {
      throw new Error('ACCOUNT_RESULT_INVALID');
    }
    let digest;
    try {
      const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(command.command_key));
      digest = Array.from(new Uint8Array(bytes), byte => byte.toString(16).padStart(2, '0')).join('');
    } catch (_) { throw new Error('ACCOUNT_RESULT_INVALID'); }
    if (receipt.command_sha256 !== digest) throw new Error('ACCOUNT_RESULT_INVALID');
    return true;
  }
  function saveLifecycle(command) {
    const key = lifecycleKey(command.account_id, command.action);
    pendingLifecycle[key] = command;
    sessionStorage.setItem(lifecycleStorageKey, JSON.stringify(pendingLifecycle));
  }
  function clearLifecycle(accountId, action) {
    delete pendingLifecycle[lifecycleKey(accountId, action)];
    try { sessionStorage.setItem(lifecycleStorageKey, JSON.stringify(pendingLifecycle)); } catch (_) {}
  }
  async function changeLifecycle(account, action, button) {
    if (accountOperations.has(account.account_id)) return;
    const archive = action === 'ARCHIVE';
    const message = archive
      ? '确认归档“' + account.name + '”？归档要求账户已停止且没有后台宿主占用。账户目录、资金、策略和历史会完整保留；不会清仓、删除或移动目录。归档后禁止后台启动。'
      : '确认解除“' + account.name + '”的归档？这只恢复账户可用状态，不会自动启动后台或策略。';
    if (!window.confirm(message)) { tell('已取消本次' + (archive ? '归档' : '恢复') + '。'); return; }
    const key = lifecycleKey(account.account_id, action);
    const prior = pendingLifecycle[key];
    const command = lifecycleCommand(
      prior, account.account_id, action,
      () => 'account-' + action.toLowerCase() + '-' + crypto.randomUUID(),
    );
    try { saveLifecycle(command); }
    catch (_) { tell('浏览器无法保存安全重试信息，本次未提交。'); return; }
    accountOperations.add(account.account_id);
    button.disabled = true;
    let confirmed = false;
    let supersededNotice = '';
    tell(archive ? '正在确认账户已停止并归档…' : '正在解除归档…');
    try {
      const result = await api('/api/accounts/status', command);
      if (!result || result.account_id !== account.account_id
          || !['ACTIVE', 'ARCHIVED'].includes(result.status)) throw new Error('ACCOUNT_RESULT_INVALID');
      const committed = await lifecycleReceiptConfirmed(result, command);
      if (result.status !== (archive ? 'ARCHIVED' : 'ACTIVE')) {
        if (!committed) throw new Error('ACCOUNT_LIFECYCLE_RESULT_UNCONFIRMED');
        supersededNotice = '原' + (archive ? '归档' : '恢复') + '命令已提交；返回的当前状态为'
          + (result.status === 'ACTIVE' ? '可用' : '已归档') + '。原命令不会再次执行；若需再次'
          + (archive ? '归档' : '恢复') + '，请重新确认。';
      }
      clearLifecycle(account.account_id, action);
      confirmed = true;
      tell(supersededNotice || (result.status === 'ARCHIVED'
        ? '账户已归档；账户目录、资金、策略和历史均保留。'
        : '账户已恢复可用；后台与策略没有自动启动。'));
    } catch (error) {
      tell((archive ? '归档未确认' : '恢复未确认') + '：' + accountErrorText(error) + '。账户文件不会被删除；确认后重试将复用同一命令。');
    } finally { accountOperations.delete(account.account_id); }
    // Release this operation once, before refreshing. A newer operation may
    // start during that read and must keep its own busy marker.
    try { await refresh(); }
    catch (_) {
      if (confirmed && !accountOperations.has(account.account_id)) {
        tell((supersededNotice || '状态已变更；') + '账户列表刷新失败，请点击刷新账户。');
      }
    }
    if (!confirmed && !accountOperations.has(account.account_id)
        && pendingLifecycleAction(account.account_id) === action) {
      const retryButton = lifecycleButtons.get(account.account_id) || button;
      retryButton.textContent = lifecycleRetryLabel(action);
      retryButton.disabled = false;
    }
  }
  async function refresh() {
    const sequence = ++refreshSequence;
    invalidateHistory('账户目录正在刷新，旧历史已清除；请明确重新读取。');
    chatDirectoryReady=false;invalidateChat('正在刷新账户目录；原未完成比较请求保留，旧回答不作为本次目录结果。');
    let body;
    try { body = await api('/api/accounts'); }
    catch (error) { if (sequence !== refreshSequence) return false; throw error; }
    if (sequence !== refreshSequence) return false;
    if (!Array.isArray(body.accounts)) throw new Error('ACCOUNT_LIST_INVALID');
    updateChatDirectory(body.accounts);
    renderComparison(body.accounts, body.comparison);
    list.replaceChildren();
    lifecycleButtons.clear();
    for (const account of body.accounts) {
      // A catalog snapshot is not a receipt for a particular command. Keep
      // the original action available until its own response is confirmed.
      const pendingAction = pendingLifecycleAction(account.account_id);
      const action = pendingAction || (account.status === 'ARCHIVED' ? 'UNARCHIVE' : 'ARCHIVE');
      const row = document.createElement('tr');
      for (const value of [account.name, account.initial_cash]) {
        const cell = document.createElement('td'); cell.textContent = value; row.appendChild(cell);
      }
      const statusCell = document.createElement('td'); row.appendChild(statusCell);
      const cell = document.createElement('td');
      const button = document.createElement('button');
      button.type = 'button'; button.className = 'btn'; button.textContent = '打开账户';
      button.disabled = account.status !== 'ACTIVE' || accountOperations.has(account.account_id);
      button.addEventListener('click', () => openAccount(account, button, statusCell, lifecycleButton));
      cell.appendChild(button);
      const lifecycleButton = document.createElement('button');
      lifecycleButton.type = 'button'; lifecycleButton.className = 'btn';
      lifecycleButton.textContent = pendingAction ? lifecycleRetryLabel(action)
        : account.status === 'ARCHIVED' ? '恢复使用' : '归档账户';
      lifecycleButton.disabled = (!pendingAction && account.status === 'ACTIVE') || accountOperations.has(account.account_id);
      lifecycleButtons.set(account.account_id, lifecycleButton);
      lifecycleButton.addEventListener('click', () => changeLifecycle(
        account, action, lifecycleButton,
      ));
      cell.appendChild(lifecycleButton);
      row.appendChild(cell); list.appendChild(row);
      const comparison = comparisonRowFor(account.account_id, body.comparison);
      if (body.comparison && body.comparison.schema === 'AQN-ACCOUNT-COMPARISON/1'
          && comparison.account_id === account.account_id
          && ['RUNNING', 'STARTING', 'OFFLINE', 'ARCHIVED', 'FAILED'].includes(comparison.host_status)) {
        statusCell.textContent = statusLabel({account_id:account.account_id,
          status:comparison.host_status, reason_code:comparison.reason_code}, account.account_id);
        if (account.status === 'ACTIVE') lifecycleButton.disabled = accountOperations.has(account.account_id)
          || (!pendingAction && comparison.host_status !== 'OFFLINE');
      } else {
        void refreshStatus(account, statusCell, account.status === 'ACTIVE' ? lifecycleButton : null, sequence);
      }
    }
    document.getElementById('accounts-empty').hidden = body.accounts.length !== 0;
    return true;
  }
  document.getElementById('accounts-refresh').addEventListener('click', () => {
    refresh().then(updated => { if (updated) tell('账户列表已更新。'); }).catch(error => tell('无法读取账户：' + accountErrorText(error)));
  });
  document.getElementById('account-create-form').addEventListener('submit', async event => {
    event.preventDefault();
    if (createButton.disabled) return;
    if (pendingCreationInvalid()) { tell(invalidCreationNotice); return; }
    const name = normalizeName(document.getElementById('account-name').value);
    const cash = normalizeCash(document.getElementById('account-cash').value);
    if (!name || cash === null) {
      tell('请填写不含控制字符、最多100个字符的账户名称及大于零、最多两位小数的本金。'); return;
    }
    if (pending) pending.initial_cash = normalizeCash(pending.initial_cash);
    // An unanswered creation can still own the catalog's PENDING operation.
    // Replacing its sole retry key would lose the only route to finish it.
    if (pending && (normalizeName(pending.name) !== name || pending.initial_cash !== cash)) {
      document.getElementById('account-name').value = pending.name;
      document.getElementById('account-cash').value = pending.initial_cash;
      tell('原创建请求的结果尚未确认，已恢复它的名称和本金。请先重试确认原请求，再创建其他账户；刷新列表不能代替原请求确认。');
      return;
    }
    const command = pending ? {name, initial_cash: cash, command_key: pending.command_key}
      : creationCommand(null, name, cash, () => 'account-' + crypto.randomUUID());
    try { sessionStorage.setItem(storageKey, JSON.stringify(command)); }
    catch (_) { tell('浏览器无法保存重试信息，本次未提交。请恢复本地存储后重试。'); return; }
    pending = command;
    createButton.disabled = true;
    tell('正在创建账户…');
    try {
      const result = await api('/api/accounts/create', command);
      if (!createdAccountMatches(result, command)) throw new Error('ACCOUNT_RESULT_INVALID');
      pending = null;
      try { sessionStorage.removeItem(storageKey); } catch (_) {}
      const createdNotice = result.account.status === 'ARCHIVED'
        ? '创建请求已确认，账户当前已归档；可在列表解除归档后打开。'
        : '账户已创建。可打开该账户继续配置策略与服务。';
      tell(createdNotice);
      try { await refresh(); } catch (_) { tell(createdNotice + '列表刷新失败，请点击刷新账户。'); }
    } catch (error) {
      tell('尚未确认创建结果：' + accountErrorText(error) + '。保持输入不变重试将复用同一请求，不重复开户。');
    } finally { createButton.disabled = false; }
  });
  refresh().then(updated => { if (updated) tell(pendingCreationInvalid() ? invalidCreationNotice
    : pending ? '发现待确认的创建请求；保持输入不变可安全重试。' : '选择账户或创建新账户。'); })
    .catch(error => tell('无法读取账户：' + accountErrorText(error)));
})();
