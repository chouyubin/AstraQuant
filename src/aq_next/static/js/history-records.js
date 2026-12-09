// A bounded snapshot of the existing server event view. No financial writes.
import { fetchEvents } from './terminal/event_stream_store.js';

const FILTERS = ['from_day', 'to_day', 'instrument_id', 'event_type', 'round_key', 'role', 'result', 'severity'];
export const HISTORY_PAGE_SIZE = 50;
export const HISTORY_CURSOR_WINDOW_PAGES = 20;
export const CLOSE_AVAILABLE_HISTORY_PAGE_SIZE = 20;
const CLOSE_AVAILABLE_CURSOR_MAX_LENGTH = 4096;
const CLOSE_AVAILABLE_QUERY_TIMEOUT_MS = 20_000;

const CLOSE_AVAILABLE_STATUS_TEXT = {
  SUBMITTED: '委托已接受（不等于已成交）',
  PARTIAL: '部分委托已接受，仍有未提交余量',
  NO_AVAILABLE: '未提交委托，请查看可卖限制与原因',
  RECOVERY_REQUIRED: '结果需核对，不能确认本批次已完成',
  UNKNOWN: '结果未知，不能确认提交或成交',
};
const CLOSE_AVAILABLE_COMPLETION_TEXT = {
  AWAITING_FILLS: '仍有委托等待成交',
  ORDERS_TERMINAL: '已提交委托均已终结，仍需核对成交量与余量',
  NO_ORDERS_SUBMITTED: '本批次没有已确认的委托提交',
  RECOVERY_REQUIRED: '委托进度需核对',
};
const CLOSE_AVAILABLE_REASON_TEXT = {
  T1_NOT_SELLABLE: '持仓尚未满足 T+1 可卖条件',
  RESERVED_BY_PENDING_SELL: '已有卖单占用了可卖数量',
  SELL_LOT_CONSTRAINT: '数量受到卖出单位或零股规则限制',
  MISSING_QUOTE: '缺少可用报价',
  QUOTE_OUTSIDE_POLICY: '报价超出当前价格规则',
  POLICY_REJECTED: '原策略或风控规则未通过',
  STALE_PLAN: '原批次计划已过期，需要在交易入口重新预览',
  CLOSE_AVAILABLE_PREVIEW_STALE: '原预览与当前账户状态已不一致',
  CLOSE_AVAILABLE_CONFIRMATION_REQUIRED: '未查到该子委托的已确认提交回执',
  CLOSE_AVAILABLE_RESULT_UNKNOWN: '该委托的结果尚无法核实',
  MANUAL_ORDER_RESULT_UNKNOWN: '人工委托结果尚无法核实',
  CLOSE_AVAILABLE_PROGRESS_UNAVAILABLE: '当前成交进度无法核实',
  CLOSE_AVAILABLE_PLAN_NOT_FOUND: '未查到原批次计划',
  CURRENT_RESULT_UNAVAILABLE: '当前金融结果不可用；原批次目录仍可查询',
  CLOSE_AVAILABLE_RESULT_UNAVAILABLE: '当前金融结果无法读取，请保留未知状态',
  PAPER_SESSION_CLOSE_PLAN_INVALID: '原批次记录损坏，无法确认其结果',
  CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED: '该旧批次标识不受原详情接口支持；计划仍保留，当前金融结果未知',
};

export function closeAvailableStatusText(status) {
  return CLOSE_AVAILABLE_STATUS_TEXT[status] || `未识别状态：${typeof status === 'string' ? status : 'UNKNOWN'}`;
}

export function closeAvailableCompletionText(state) {
  return CLOSE_AVAILABLE_COMPLETION_TEXT[state] || '当前完成状态未知';
}

export function closeAvailableReasonText(code) {
  return CLOSE_AVAILABLE_REASON_TEXT[code] || `原因代码：${typeof code === 'string' ? code : 'UNKNOWN'}`;
}

export function closeAvailableQuantityText(value) {
  return Number.isSafeInteger(value) && value >= 0 ? String(value) : '未知';
}

export function closeAvailableFeeText(value) {
  return typeof value === 'string' && /^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(value)
    ? `${value} 元` : '未知（未确认）';
}

export function closeAvailableDetailKeySupported(value) {
  return typeof value === 'string' && value.trim().length > 0 && value.length <= 256
    && !/[\u0000-\u001f\u007f]/.test(value);
}
const SERVER_HISTORY_EXPORT_MAX_RECORDS = 100_000;
const SERVER_HISTORY_EXPORT_MAX_BYTES = 64 * 1024 * 1024;
const SERVER_HISTORY_EXPORT_DEADLINE_MS = 10 * 60 * 1000;
const SERVER_HISTORY_EXPORT_POLL_MS = 350;
const SERVER_HISTORY_EXPORT_CLEANUP_DEADLINE_MS = 15 * 1000;
const SERVER_HISTORY_EXPORT_BASE_FIELDS = [
  'account_id', 'cancel_url', 'download_url', 'expires_at', 'export_id', 'filters',
  'format', 'generation', 'progress', 'schema', 'status', 'status_url', 'through_event_id',
];
const SERVER_HISTORY_EXPORT_PROGRESS_FIELDS = [
  'bytes_written', 'max_bytes', 'max_records', 'pages_read', 'phase', 'records_written', 'total_records',
].sort().join(',');

function failure(code, message, details = {}) {
  return Object.assign(new Error(message), { code, ...details });
}

const closeQuantity = (value) => Number.isSafeInteger(value) && value >= 0;
const closeKey = (value) => typeof value === 'string' && value.length > 0 && value.length <= 256;
const closeDigest = (value) => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const closeStatus = (value) => Object.hasOwn(CLOSE_AVAILABLE_STATUS_TEXT, value);

function closeAvailablePage(value, accountId, cursor, cut) {
  const invalid = () => { throw failure('CLOSE_HISTORY_PAGE_INVALID', '清仓目录格式或账户范围不一致，请刷新目录'); };
  if (!value || value.schema !== 'AQN-CLOSE-AVAILABLE-RESULT-PAGE/1'
      || value.account_id !== accountId || !closeKey(value.session_id)
      || value.read_only !== true || value.order !== 'SEQUENCE_DESC'
      || value.financial_state_scope !== 'CURRENT_READ_NOT_CUT_SNAPSHOT'
      || !closeQuantity(value.through?.sequence)
      || !(value.through.sequence === 0 ? value.through.digest === 'GENESIS' : closeDigest(value.through.digest))
      || value.limit !== CLOSE_AVAILABLE_HISTORY_PAGE_SIZE
      || !Array.isArray(value.items) || value.items.length > value.limit
      || !Number.isSafeInteger(value.scan_limit) || value.scan_limit < 1 || value.scan_limit > 256
      || !closeQuantity(value.scanned_count) || value.scanned_count < value.items.length || value.scanned_count > value.scan_limit
      || !(value.next_cursor === null || (typeof value.next_cursor === 'string'
        && value.next_cursor.length > 0 && value.next_cursor.length <= CLOSE_AVAILABLE_CURSOR_MAX_LENGTH
        && value.next_cursor !== cursor))) invalid();
  if (cut && (cut.sessionId !== value.session_id || cut.sequence !== value.through.sequence
      || cut.digest !== value.through.digest)) {
    throw failure('CLOSE_HISTORY_SCOPE_CHANGED', '账户会话或目录截点已变化，请刷新目录');
  }
  let previousSequence = Infinity;
  for (const item of value.items) {
    if (!item || !Number.isSafeInteger(item.sequence) || item.sequence < 1
        || item.sequence > value.through.sequence || item.sequence >= previousSequence
        || !['VALID', 'CORRUPT'].includes(item.record_status) || !closeStatus(item.status)
        || item.read_only !== true || typeof item.current_result_available !== 'boolean'
        || !closeDigest(item.state_digest) || !closeDigest(item.attention_digest)
        || !((typeof item.command_key === 'string' && item.command_key.length > 0)
          || (item.record_status === 'CORRUPT' && item.command_key === null))
        || (item.command_key === null ? item.result_locator !== null : item.result_locator?.command_key !== item.command_key)
        || (!item.current_result_available && (item.status !== 'UNKNOWN' || item.ledger_version !== null
          || item.requires_new_preview !== null))) invalid();
    previousSequence = item.sequence;
    const summary = item.summary;
    if (summary === null && item.record_status === 'CORRUPT') continue;
    if (!summary || !closeQuantity(summary.instrument_count) || !Array.isArray(summary.instruments)
        || summary.instruments.length > 8 || summary.instruments.length > summary.instrument_count
        || summary.instruments.some((instrument) => typeof instrument !== 'string' || !instrument || instrument.length > 128)
        || typeof summary.instruments_truncated !== 'boolean'
        || !closeQuantity(summary.initial_held_quantity) || !closeQuantity(summary.planned_quantity)) invalid();
    for (const field of ['submitted_quantity', 'filled_quantity', 'pending_fill_quantity',
      'terminal_without_fill_quantity', 'residual_quantity']) {
      if (!(summary[field] === null || closeQuantity(summary[field]))) invalid();
      if (!item.current_result_available && summary[field] !== null) invalid();
    }
    if (!(summary.estimated_fee_total === null || (typeof summary.estimated_fee_total === 'string'
      && /^(?:0|[1-9]\d*)(?:\.\d+)?$/.test(summary.estimated_fee_total)))) invalid();
  }
  return structuredClone(value);
}

function closeAvailableDetail(value, accountId, commandKey) {
  if (!value || value.schema !== 'AQN-CLOSE-AVAILABLE-RESULT/1' || value.read_only !== true
      || value.account_id !== accountId || value.command_key !== commandKey
      || value.receipt_state_meaning !== 'ACCEPTED_IS_NOT_FILLED' || !closeStatus(value.status)
      || !Array.isArray(value.items) || value.items.some((item) => !item
        || typeof item.instrument_id !== 'string' || !item.instrument_id
        || (item.residual_reasons !== undefined && (!Array.isArray(item.residual_reasons)
          || item.residual_reasons.some((reason) => typeof reason !== 'string')))
        || (item.order_states !== undefined && (!Array.isArray(item.order_states)
          || item.order_states.some((order) => !order || typeof order !== 'object'))))) {
    throw failure('CLOSE_HISTORY_DETAIL_INVALID', '原批次结果格式或账户范围不一致');
  }
  return structuredClone(value);
}

// Retain the visible page, first page and a bounded cursor window. The first
// page has no request cursor, so returning to it must not acquire a new cut.
// Financial values reflect each page's read time, not the directory cut time.
export class CloseAvailableHistoryQuery {
  constructor(onChange, request) {
    this.onChange = onChange;
    this.request = request;
    this.accountId = null;
    this.serial = 0;
    this.detailSerial = 0;
    this.controller = null;
    this.detailController = null;
    this.loading = false;
    this.error = null;
    this.result = null;
    this.firstPage = null;
    this.cut = null;
    this.pageStarts = [null];
    this.pageIndex = 0;
    this.windowStartPageIndex = 0;
    this.detail = null;
    this.detailError = null;
    this.detailLoading = false;
    this.selectedKey = null;
  }

  notify() { this.onChange?.(this); }
  get hasPrevious() { return !!this.result && this.pageIndex > this.windowStartPageIndex; }

  _clearDetail() {
    this.detailSerial += 1;
    this.detailController?.abort();
    this.detailController = null;
    this.detailLoading = false;
    this.detail = null;
    this.detailError = null;
    this.selectedKey = null;
  }

  _reset() {
    this.serial += 1;
    this.controller?.abort();
    this.controller = null;
    this.loading = false;
    this.result = null;
    this.firstPage = null;
    this.error = null;
    this.cut = null;
    this.pageStarts = [null];
    this.pageIndex = 0;
    this.windowStartPageIndex = 0;
    this._clearDetail();
  }

  async setAccountId(accountId, { commandKey = null } = {}) {
    const nextAccount = closeKey(accountId) ? accountId : null;
    if (nextAccount === this.accountId) return;
    this._reset();
    this.accountId = nextAccount;
    this.notify();
    if (!nextAccount) return;
    const serial = this.serial;
    await this._loadPage(null, 0);
    // Notification links may refer to an older batch outside the visible page.
    // They retain their original command key and are bound to this account read.
    if (commandKey !== null && this.accountId === nextAccount && this.serial === serial + 1) {
      await this.select(commandKey, { allowOutsidePage: true });
    }
  }

  async refresh() {
    this._reset();
    this.notify();
    if (this.accountId) await this._loadPage(null, 0);
  }

  async _loadPage(cursor, pageIndex) {
    if (!this.accountId || this.loading) return;
    this._clearDetail();
    const serial = ++this.serial;
    const accountId = this.accountId;
    const controller = new AbortController();
    this.controller = controller;
    this.loading = true;
    this.error = null;
    this.notify();
    try {
      const value = await this.request('/api/workbench/close_available_results_page', {
        ...(cursor === null ? {} : { cursor }), limit: CLOSE_AVAILABLE_HISTORY_PAGE_SIZE,
      }, { signal: controller.signal, timeoutMs: CLOSE_AVAILABLE_QUERY_TIMEOUT_MS });
      if (serial !== this.serial) return;
      const page = closeAvailablePage(value, accountId, cursor, this.cut);
      const offset = pageIndex - this.windowStartPageIndex;
      if (offset < 0 || offset > this.pageStarts.length
          || (offset < this.pageStarts.length && this.pageStarts[offset] !== cursor)) {
        throw failure('CLOSE_HISTORY_CURSOR_CHANGED', '目录游标范围变化，请刷新目录');
      }
      if (offset === this.pageStarts.length) this.pageStarts.push(cursor);
      if (this.pageStarts.length > HISTORY_CURSOR_WINDOW_PAGES) {
        this.pageStarts.shift();
        this.windowStartPageIndex += 1;
      }
      this.cut = { sessionId: page.session_id, sequence: page.through.sequence, digest: page.through.digest };
      this.result = page;
      if (pageIndex === 0) this.firstPage = page;
      this.pageIndex = pageIndex;
    } catch (error) {
      if (serial === this.serial) {
        this.error = error;
        this.result = null;
        this.firstPage = null;
        this.cut = null;
        this.pageStarts = [null];
        this.pageIndex = 0;
        this.windowStartPageIndex = 0;
      }
    } finally {
      if (serial === this.serial) {
        this.loading = false;
        this.controller = null;
        this.notify();
      }
    }
  }

  async nextPage() {
    if (!this.loading && this.result?.next_cursor) await this._loadPage(this.result.next_cursor, this.pageIndex + 1);
  }

  async previousPage() {
    if (!this.loading && this.hasPrevious) {
      const pageIndex = this.pageIndex - 1;
      if (pageIndex === 0 && this.firstPage) {
        this._clearDetail();
        this.result = this.firstPage;
        this.pageIndex = 0;
        this.notify();
        return;
      }
      await this._loadPage(this.pageStarts[pageIndex - this.windowStartPageIndex], pageIndex);
    }
  }

  async select(commandKey, { allowOutsidePage = false } = {}) {
    if (!this.accountId || this.loading) return;
    this._clearDetail();
    if (!closeAvailableDetailKeySupported(commandKey)) {
      this.detailError = failure('CLOSE_HISTORY_DETAIL_KEY_UNSUPPORTED', '该旧批次标识不受原详情接口支持；保留目录与计划，不发送详情请求');
      this.notify();
      return;
    }
    if (!allowOutsidePage
      && !this.result?.items.some((item) => item.result_locator?.command_key === commandKey)) {
      this.detailError = failure('CLOSE_HISTORY_LOCATOR_INVALID', '批次定位信息无效，请从有效目录记录查看详情');
      this.notify();
      return;
    }
    const serial = this.detailSerial;
    const accountId = this.accountId;
    const controller = new AbortController();
    this.detailController = controller;
    this.selectedKey = commandKey;
    this.detailLoading = true;
    this.notify();
    try {
      const value = await this.request('/api/workbench/close_available_result', { command_key: commandKey }, {
        preserveCommandKey: true, signal: controller.signal, timeoutMs: CLOSE_AVAILABLE_QUERY_TIMEOUT_MS,
      });
      if (serial === this.detailSerial) this.detail = closeAvailableDetail(value, accountId, commandKey);
    } catch (error) {
      if (serial === this.detailSerial) this.detailError = error;
    } finally {
      if (serial === this.detailSerial) {
        this.detailLoading = false;
        this.detailController = null;
        this.notify();
      }
    }
  }
}

const CLOSE_ARCHIVE_REASON_TEXT = {
  ARCHIVE_SESSION_HEAD_UNANCHORED: '原归档没有保留可核验的会话末端锚点，计划仍属未验证历史',
  ARCHIVE_JOBS_HISTORY_UNVERIFIED: '旧任务历史未获核验，不能用当前任务记录证明旧归档',
  ARCHIVE_PROFILE_BINDING_UNVERIFIED: '归档与当前档案位置的原绑定未获核验',
  ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE: '归档仅保留原计划，当前委托、成交、余量与费用未知',
  ARCHIVE_SIDECAR_UNRESOLVED: '存在未解决的归档数据库附属文件，暂不能读取归档计划',
  PAPER_SESSION_ARCHIVE_SIDECAR_UNRESOLVED: '存在未解决的归档数据库附属文件，暂不能读取归档计划',
  CLOSE_AVAILABLE_ARCHIVE_CURSOR_EXPIRED: '本次发现游标已过期，请手动重新发现归档',
  CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED: '归档定位已过期，请手动重新发现归档',
  CLOSE_AVAILABLE_ARCHIVE_CURSOR_INVALID: '本次发现游标已失效，请手动重新发现归档',
  CLOSE_AVAILABLE_ARCHIVE_REF_INVALID: '归档定位与当前账户或生命周期不一致，请手动重新发现归档',
  CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED: '归档目录已变化，请手动重新发现归档',
  CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED: '归档文件身份已变化，请手动重新发现归档',
  PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED: '归档文件身份已变化，请手动重新发现归档',
  PAPER_SESSION_ARCHIVE_DIRECTORY_CHANGED: '归档目录已变化，请手动重新发现归档',
  PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED: '本次归档读取达到资源预算，暂不可读；不能据此认定损坏或没有记录',
  PAPER_SESSION_ARCHIVE_READ_BUDGET_UNAVAILABLE: '归档读取预算保护不可用，暂不能读取',
  PAPER_SESSION_HANDLE_INTEGRITY_FAILURE: '归档记录完整性核验失败，无法确认计划内容',
  PAPER_SESSION_CLOSE_PLAN_INVALID: '原归档批次记录损坏，无法确认该计划',
  CLOSE_AVAILABLE_PLAN_INVALID: '原归档计划格式无效，无法确认该计划',
  CLOSE_AVAILABLE_ARCHIVE_UNREADABLE: '原归档暂不可读，不能据此认定没有记录',
  CLOSE_AVAILABLE_ARCHIVE_UNAVAILABLE: '原归档来源不可用，请保留未知状态',
  PAPER_SESSION_ARCHIVE_UNAVAILABLE: '原归档来源不可用，请保留未知状态',
  CLOSE_HISTORY_ARCHIVE_DIRECTORY_INVALID: '归档目录格式或账户范围不一致，请手动重新发现归档',
  CLOSE_HISTORY_ARCHIVE_PLANS_INVALID: '归档计划格式、原会话或固定截点不一致，请手动重新发现归档',
  CLOSE_HISTORY_ARCHIVE_SELECTION_INVALID: '只能选择当前目录页中可读的归档定位',
};

export function closeAvailableArchiveReasonText(code) {
  return CLOSE_ARCHIVE_REASON_TEXT[code] || closeAvailableReasonText(code);
}

const archiveToken = (value) => typeof value === 'string' && value.length > 0 && value.length <= 4096;
const archiveReasons = (value) => Array.isArray(value) && value.every((reason) => typeof reason === 'string' && reason.length > 0);
const archiveUnverifiedReasons = (value) => archiveReasons(value)
  && value.includes('ARCHIVE_SESSION_HEAD_UNANCHORED') && value.includes('ARCHIVE_JOBS_HISTORY_UNVERIFIED');
const archiveRediscoveryCode = (code) => [
  'CLOSE_AVAILABLE_ARCHIVE_CURSOR_EXPIRED', 'CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED',
  'CLOSE_AVAILABLE_ARCHIVE_CURSOR_INVALID', 'CLOSE_AVAILABLE_ARCHIVE_REF_INVALID',
  'CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED', 'CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED',
  'PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED', 'PAPER_SESSION_ARCHIVE_DIRECTORY_CHANGED',
  'PAPER_SESSION_CLOSE_CURSOR_INVALID', 'CLOSE_HISTORY_ARCHIVE_DIRECTORY_INVALID',
  'CLOSE_HISTORY_ARCHIVE_PLANS_INVALID',
].includes(code);

function archiveError(error) {
  const code = error?.code || error?.body?.error_code || error?.body?.code || 'CLOSE_AVAILABLE_ARCHIVE_UNAVAILABLE';
  return failure(code, closeAvailableArchiveReasonText(code));
}

function validArchivePageBounds(value, cursor) {
  return value.limit === CLOSE_AVAILABLE_HISTORY_PAGE_SIZE && Array.isArray(value.items)
    && value.items.length <= value.limit && closeQuantity(value.scanned_count)
    && value.scanned_count >= value.items.length && value.scan_limit === 256
    && value.scanned_count <= value.scan_limit
    && (value.next_cursor === null || (archiveToken(value.next_cursor) && value.next_cursor !== cursor));
}

function closeArchiveDirectory(value, accountId, cursor) {
  const invalid = () => { throw archiveError({ code: 'CLOSE_HISTORY_ARCHIVE_DIRECTORY_INVALID' }); };
  if (!value || value.schema !== 'AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1'
      || value.account_id !== accountId || value.read_only !== true
      || value.source !== 'REASSEMBLY_SESSION_ARCHIVES' || value.discovery_scope !== 'IDENTITY_PINNED_DIRECTORY_SCAN'
      || !['SIDECAR_PREFLIGHT', 'ARCHIVES', 'COMPLETE'].includes(value.scan_phase)
      || !['SCANNING', 'READY', 'UNVERIFIED_BLOCKED'].includes(value.readiness)
      || !archiveReasons(value.discovery_issues) || value.locator_ttl_seconds !== 120
      || !validArchivePageBounds(value, cursor)
      || (value.scan_phase === 'COMPLETE') !== (value.next_cursor === null)
      || (value.scan_phase === 'SIDECAR_PREFLIGHT') !== (value.readiness === 'SCANNING')
      || (value.readiness === 'UNVERIFIED_BLOCKED' && !value.discovery_issues.length)
      || (value.readiness === 'READY' && value.discovery_issues.length)) invalid();
  const references = new Set();
  for (const item of value.items) {
    if (!item || item.account_id !== accountId || item.read_only !== true
        || typeof item.archive_name !== 'string' || !item.archive_name || /[\\/]/.test(item.archive_name)
        || !(item.session_id === null || closeKey(item.session_id))
        || item.verification_status !== 'UNVERIFIED' || !archiveReasons(item.verification_reasons)
        || typeof item.plan_readable !== 'boolean'
        || (item.plan_readable ? (!archiveToken(item.archive_ref) || !closeKey(item.session_id)
          || !archiveUnverifiedReasons(item.verification_reasons) || item.error_code !== null
          || value.readiness !== 'READY') : (item.archive_ref !== null
          || typeof item.error_code !== 'string' || !item.error_code))) invalid();
    if (item.archive_ref !== null && references.has(item.archive_ref)) invalid();
    if (item.archive_ref !== null) references.add(item.archive_ref);
  }
  return structuredClone(value);
}

function closeArchivePlans(value, accountId, archive, cursor, cut) {
  const invalid = () => { throw archiveError({ code: 'CLOSE_HISTORY_ARCHIVE_PLANS_INVALID' }); };
  if (!value || value.schema !== 'AQN-CLOSE-AVAILABLE-RESULT-PAGE/1' || value.account_id !== accountId
      || value.session_id !== archive.session_id || value.archive_ref !== archive.archive_ref
      || value.source !== 'ARCHIVED_SESSION' || value.read_only !== true || value.order !== 'SEQUENCE_DESC'
      || value.verification_status !== 'UNVERIFIED' || !archiveUnverifiedReasons(value.verification_reasons)
      || value.financial_state_scope !== 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN'
      || !closeQuantity(value.through?.sequence)
      || !(value.through.sequence === 0 ? value.through.digest === 'GENESIS' : closeDigest(value.through.digest))
      || !validArchivePageBounds(value, cursor)
      || (cut && (cut.sequence !== value.through.sequence || cut.digest !== value.through.digest))) invalid();
  let previousSequence = Infinity;
  for (const item of value.items) {
    if (!item || !Number.isSafeInteger(item.sequence) || item.sequence < 1
        || item.sequence > value.through.sequence || item.sequence >= previousSequence
        || !['VALID', 'CORRUPT'].includes(item.record_status)
        || !((typeof item.command_key === 'string' && item.command_key.length > 0)
          || (item.record_status === 'CORRUPT' && item.command_key === null))
        || item.source !== 'ARCHIVED_SESSION' || item.read_only !== true || item.status !== 'UNKNOWN'
        || item.current_result_available !== false || item.completion_state !== null
        || item.ledger_version !== null || item.requires_new_preview !== null || item.result_locator !== null
        || typeof item.error_code !== 'string' || !item.error_code
        || item.verification_status !== 'UNVERIFIED' || !archiveUnverifiedReasons(item.verification_reasons)
        || JSON.stringify(item.verification_reasons) !== JSON.stringify(value.verification_reasons)
        || !closeDigest(item.state_digest) || !closeDigest(item.attention_digest)
        || item.archive_locator?.archive_ref !== archive.archive_ref || item.archive_locator?.session_id !== archive.session_id
        || item.archive_locator?.sequence !== item.sequence || item.archive_locator?.command_key !== item.command_key) invalid();
    previousSequence = item.sequence;
    const summary = item.summary;
    if (summary === null && item.record_status === 'CORRUPT') continue;
    if (!summary || !closeQuantity(summary.instrument_count) || !Array.isArray(summary.instruments)
        || summary.instruments.length > 8 || summary.instruments.length > summary.instrument_count
        || summary.instruments.some((instrument) => typeof instrument !== 'string' || !instrument || instrument.length > 128)
        || typeof summary.instruments_truncated !== 'boolean' || !closeQuantity(summary.initial_held_quantity)
        || !closeQuantity(summary.planned_quantity) || summary.estimated_fee_total !== null
        || ['submitted_quantity', 'filled_quantity', 'pending_fill_quantity', 'terminal_without_fill_quantity', 'residual_quantity']
          .some((field) => summary[field] !== null)) invalid();
  }
  return structuredClone(value);
}

// Archive discovery and plan reads are separate from current financial result
// reads. Discovery cursors are one-way: earlier directory pages stay local only.
export class CloseAvailableArchiveQuery {
  constructor(onChange, request) {
    this.onChange = onChange;
    this.request = request;
    this.accountId = null;
    this._directorySerial = 0;
    this._planSerial = 0;
    this._directoryController = null;
    this._planController = null;
    this._resetDirectory();
  }

  notify() { this.onChange?.(this); }
  get directoryHasPrevious() { return !!this.directory && this.directoryPageIndex > this.directoryWindowStartPageIndex; }
  get planHasPrevious() { return !!this.plans && this.planPageIndex > this.planWindowStartPageIndex; }

  _resetPlans() {
    this._planSerial += 1;
    this._planController?.abort();
    this._planController = null;
    this.selectedArchive = null;
    this.plans = null;
    this.planLoading = false;
    this.planError = null;
    this.planPageIndex = 0;
    this.planWindowStartPageIndex = 0;
    this._planStarts = [null];
    this._firstPlanPage = null;
    this._planCut = null;
  }

  _resetDirectory() {
    this._directorySerial += 1;
    this._directoryController?.abort();
    this._directoryController = null;
    this.directory = null;
    this.directoryLoading = false;
    this.directoryError = null;
    this.directoryPageIndex = 0;
    this.directoryWindowStartPageIndex = 0;
    this.needsRediscovery = false;
    this._directoryPages = [];
    this._resetPlans();
  }

  setAccountId(accountId) {
    const next = closeKey(accountId) ? accountId : null;
    if (next === this.accountId) return;
    this._resetDirectory();
    this.accountId = next;
    this.notify();
  }

  async discover() {
    this._resetDirectory();
    this.notify();
    if (this.accountId) await this._loadDirectory(null, 0);
  }

  _setError(error, target) {
    const problem = archiveError(error);
    this[`${target}Error`] = problem;
    if (archiveRediscoveryCode(problem.code)) {
      this.needsRediscovery = true;
      this.plans = null;
      this._firstPlanPage = null;
      this._planCut = null;
    }
  }

  async _loadDirectory(cursor, pageIndex) {
    this._resetPlans();
    const serial = ++this._directorySerial;
    const accountId = this.accountId;
    const controller = new AbortController();
    this._directoryController = controller;
    this.directoryLoading = true;
    this.directoryError = null;
    this.notify();
    try {
      const value = await this.request('/api/workbench/close_available_archives_page', {
        ...(cursor === null ? {} : { cursor }), limit: CLOSE_AVAILABLE_HISTORY_PAGE_SIZE,
      }, { signal: controller.signal, timeoutMs: CLOSE_AVAILABLE_QUERY_TIMEOUT_MS });
      if (serial !== this._directorySerial) return;
      const page = closeArchiveDirectory(value, accountId, cursor);
      this._directoryPages.push({ index: pageIndex, page });
      if (this._directoryPages.length > HISTORY_CURSOR_WINDOW_PAGES) this._directoryPages.shift();
      this.directoryWindowStartPageIndex = this._directoryPages[0].index;
      this.directoryPageIndex = pageIndex;
      this.directory = page;
    } catch (error) {
      if (serial === this._directorySerial) this._setError(error, 'directory');
    } finally {
      if (serial === this._directorySerial) {
        this.directoryLoading = false;
        this._directoryController = null;
        this.notify();
      }
    }
  }

  _showDirectoryPage(entry) {
    this._resetPlans();
    this.directory = entry.page;
    this.directoryPageIndex = entry.index;
    this.directoryError = null;
    this.notify();
  }

  async nextDirectoryPage() {
    if (this.directoryLoading || this.needsRediscovery || !this.directory?.next_cursor) return;
    const nextIndex = this.directoryPageIndex + 1;
    const cached = this._directoryPages.find((entry) => entry.index === nextIndex);
    if (cached) { this._showDirectoryPage(cached); return; }
    await this._loadDirectory(this.directory.next_cursor, nextIndex);
  }

  previousDirectoryPage() {
    if (this.directoryLoading || this.needsRediscovery || !this.directoryHasPrevious) return;
    const cached = this._directoryPages.find((entry) => entry.index === this.directoryPageIndex - 1);
    if (cached) this._showDirectoryPage(cached);
  }

  async selectArchive(archiveRef) {
    if (!this.accountId || this.directoryLoading || this.needsRediscovery) return;
    this._resetPlans();
    const selected = this.directory?.items.find((item) => item.plan_readable && item.archive_ref === archiveRef);
    if (!archiveToken(archiveRef) || !selected) {
      this._setError({ code: 'CLOSE_HISTORY_ARCHIVE_SELECTION_INVALID' }, 'plan');
      this.notify();
      return;
    }
    this.selectedArchive = structuredClone(selected);
    await this._loadPlans(null, 0);
  }

  async _loadPlans(cursor, pageIndex) {
    const serial = ++this._planSerial;
    const accountId = this.accountId;
    const archive = this.selectedArchive;
    const controller = new AbortController();
    this._planController = controller;
    this.planLoading = true;
    this.planError = null;
    this.notify();
    try {
      const value = await this.request('/api/workbench/archived_close_available_results_page', {
        archive_ref: archive.archive_ref, ...(cursor === null ? {} : { cursor }), limit: CLOSE_AVAILABLE_HISTORY_PAGE_SIZE,
      }, { signal: controller.signal, timeoutMs: CLOSE_AVAILABLE_QUERY_TIMEOUT_MS });
      if (serial !== this._planSerial) return;
      const page = closeArchivePlans(value, accountId, archive, cursor, this._planCut);
      const offset = pageIndex - this.planWindowStartPageIndex;
      if (offset < 0 || offset > this._planStarts.length
          || (offset < this._planStarts.length && this._planStarts[offset] !== cursor)) {
        throw archiveError({ code: 'CLOSE_HISTORY_ARCHIVE_PLANS_INVALID' });
      }
      if (offset === this._planStarts.length) this._planStarts.push(cursor);
      if (this._planStarts.length > HISTORY_CURSOR_WINDOW_PAGES) {
        this._planStarts.shift();
        this.planWindowStartPageIndex += 1;
      }
      this.plans = page;
      if (pageIndex === 0) this._firstPlanPage = page;
      this._planCut = { ...page.through };
      this.planPageIndex = pageIndex;
    } catch (error) {
      if (serial === this._planSerial) {
        this.plans = null;
        this._setError(error, 'plan');
      }
    } finally {
      if (serial === this._planSerial) {
        this.planLoading = false;
        this._planController = null;
        this.notify();
      }
    }
  }

  async nextPlanPage() {
    if (this.planLoading || this.needsRediscovery || !this.plans?.next_cursor) return;
    await this._loadPlans(this.plans.next_cursor, this.planPageIndex + 1);
  }

  async previousPlanPage() {
    if (this.planLoading || this.needsRediscovery || !this.planHasPrevious) return;
    const pageIndex = this.planPageIndex - 1;
    if (pageIndex === 0 && this._firstPlanPage) {
      this.plans = this._firstPlanPage;
      this.planPageIndex = 0;
      this.planError = null;
      this.notify();
      return;
    }
    await this._loadPlans(this._planStarts[pageIndex - this.planWindowStartPageIndex], pageIndex);
  }
}

function selectFilters(filters) {
  const selected = {};
  for (const [key, value] of Object.entries(filters)) {
    if (!FILTERS.includes(key) || typeof value !== 'string' || value.length > 200) {
      throw failure('HISTORY_FILTER_INVALID', '历史筛选参数无效。');
    }
    if (value.trim()) selected[key] = value.trim();
  }
  return selected;
}

function isUninitializedEventIndex(page, { accountId, since, through, generation }) {
  return since === 0
    && through === null
    && generation === null
    && page.account_id === accountId
    && Array.isArray(page.events)
    && page.events.length === 0
    && page.generation === null
    && page.through_event_id === 0
    && page.latest_event_id === 0
    && page.has_more === false
    && page.next_since === null
    && page.projection?.status === 'CACHE_ONLY'
    && page.projection?.source_progress === 'UNKNOWN';
}

function validatePage(page, { accountId, since, through, generation, expectedProjectionStatus = null }) {
  if (!page.projection || page.projection.code || typeof page.projection.has_more !== 'boolean') {
    throw failure('HISTORY_SOURCE_NOT_CONNECTED', '历史来源投影尚未接通。');
  }
  if (expectedProjectionStatus !== null
      && page.projection.status !== expectedProjectionStatus) {
    throw failure('HISTORY_SCOPE_CHANGED', '历史来源所有者证明已变化，请重新查询。');
  }
  if (page.projection.has_more) {
    throw failure('HISTORY_SOURCE_CATCHUP_PENDING', '源记录仍在补齐；当前页与导出均不完整。');
  }
  if (isUninitializedEventIndex(page, { accountId, since, through, generation })) {
    throw failure('HISTORY_EVENT_INDEX_NOT_READY', '暂无可读取的历史事件，事件索引尚未建立');
  }
  const boundary = through ?? page.through_event_id;
  const sourceGeneration = generation ?? page.generation;
  if (!Number.isSafeInteger(boundary) || boundary < 0
      || typeof sourceGeneration !== 'string' || !sourceGeneration) {
    throw failure('HISTORY_RESPONSE_INVALID', '历史响应缺少固定查询边界。');
  }
  if (page.account_id !== accountId || page.generation !== sourceGeneration
      || page.through_event_id !== boundary
      || !Number.isSafeInteger(page.latest_event_id) || page.latest_event_id < boundary) {
    throw failure('HISTORY_SCOPE_CHANGED', '账户、事件代际或固定查询边界已变化，请重新查询。');
  }
  if (page.events.length > HISTORY_PAGE_SIZE) {
    throw failure('HISTORY_RESPONSE_INVALID', '历史分页超过页面上限。');
  }
  let cursor = since;
  for (const event of page.events) {
    if (!Number.isSafeInteger(event.event_id) || event.event_id <= cursor || event.event_id > boundary
        || event.account_id !== accountId) {
      throw failure('HISTORY_RESPONSE_INVALID', '历史记录的账户、顺序或固定边界不一致。');
    }
    cursor = event.event_id;
  }
  if (page.has_more) {
    if (!page.events.length || page.next_since !== cursor) {
      throw failure('HISTORY_RESPONSE_INVALID', '历史分页游标未严格推进。');
    }
  } else if (page.next_since !== null) {
    throw failure('HISTORY_RESPONSE_INVALID', '历史终页游标无效。');
  }
  return { boundary, generation: sourceGeneration };
}

export async function queryPaperHistoryPage(
  accountId,
  filters = {},
  { since = 0, through = null, generation = null, expectedProjectionStatus = null, fetchImpl, signal } = {},
) {
  if (typeof accountId !== 'string' || !accountId) throw failure('HISTORY_ACCOUNT_REQUIRED', '请先打开现金 Paper 账户。');
  if (!Number.isSafeInteger(since) || since < 0
      || (through !== null && (!Number.isSafeInteger(through) || through < since))
      || (generation !== null && (typeof generation !== 'string' || !generation))) {
    throw failure('HISTORY_CURSOR_INVALID', '历史分页游标无效。');
  }
  const selected = selectFilters(filters);
  const page = await fetchEvents({
    ...selected, since, limit: HISTORY_PAGE_SIZE, through, generation, signal,
  }, fetchImpl);
  const scope = validatePage(page, { accountId, since, through, generation, expectedProjectionStatus });
  return {
    schema: 'AQN-PAPER-HISTORY-VIEW/1', account_id: accountId,
    execution_authority: false, scope: 'SOURCE_EVENT_VIEW',
    queried_at: new Date().toISOString(), filters: selected,
    through_event_id: scope.boundary, generation: scope.generation,
    source_projection: structuredClone(page.projection),
    page_size: HISTORY_PAGE_SIZE, record_count: page.events.length,
    page_has_more: page.has_more, page_next_since: page.next_since,
    events: structuredClone(page.events),
  };
}

// Kept as the public query name; it now returns one bounded page, not an eager archive.
export async function queryPaperHistory(accountId, filters = {}, fetchImpl) {
  return queryPaperHistoryPage(accountId, filters, { fetchImpl });
}

// RFC-style quoting plus spreadsheet text escaping; original JSON stays exact.
function csvCell(value) {
  let text = value == null ? '' : typeof value === 'object' ? JSON.stringify(value) : String(value);
  if (/^[=+\-@\t\r\n]/.test(text) || /^[=+\-@]/.test(text.trimStart())) text = "'" + text;
  return '"' + text.replaceAll('"', '""') + '"';
}

export function historyCsv(snapshot) {
  return '\uFEFF' + [historyCsvHeader(), ...snapshot.events.map(historyCsvRow)].join('\r\n') + '\r\n';
}

const CSV_COLUMNS = ['account_id', 'event_id', 'type', 'trading_day', 'occurred_at', 'time_basis',
  'recorded_at', 'symbol', 'round_key', 'task_key', 'source', 'source_seq', 'digest',
  'order_id', 'fill_id', 'ledger_version', 'quantity', 'price', 'fee', 'payload', 'references'];

export function historyCsvHeader() {
  return CSV_COLUMNS.map(csvCell).join(',');
}

export function historyCsvRow(event) {
  const row = { ...event, order_id: event.references?.order_id, fill_id: event.references?.fill_id,
    ledger_version: event.references?.ledger_version,
    quantity: event.payload?.quantity, price: event.payload?.price, fee: event.payload?.fee };
  return CSV_COLUMNS.map((key) => csvCell(row[key])).join(',');
}

function throwIfAborted(signal) {
  if (!signal?.aborted) return;
  throw failure('HISTORY_EXPORT_CANCELLED', '历史导出已取消；未提交部分文件。');
}

function validateExportSnapshot(snapshot) {
  if (!snapshot || snapshot.schema !== 'AQN-PAPER-HISTORY-VIEW/1'
      || snapshot.execution_authority !== false || snapshot.scope !== 'SOURCE_EVENT_VIEW'
      || typeof snapshot.account_id !== 'string' || !snapshot.account_id
      || !Number.isSafeInteger(snapshot.through_event_id) || snapshot.through_event_id < 0
      || typeof snapshot.generation !== 'string' || !snapshot.generation
      || !snapshot.source_projection || snapshot.source_projection.code
      || snapshot.source_projection.has_more !== false) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '当前历史页缺少可验证的固定导出范围。');
  }
}

async function* fixedRangePages(snapshot, { fetchImpl, signal, onProgress } = {}) {
  let since = 0;
  let pages = 0;
  let records = 0;
  for (;;) {
    throwIfAborted(signal);
    const page = await queryPaperHistoryPage(snapshot.account_id, snapshot.filters, {
      since,
      through: snapshot.through_event_id,
      generation: snapshot.generation,
      expectedProjectionStatus: snapshot.source_projection?.status ?? null,
      fetchImpl,
      signal,
    });
    pages += 1;
    records += page.events.length;
    onProgress?.({ phase: 'READING', pages, records, total_records: null });
    yield { ...page, export_pages: pages, export_records: records };
    if (!page.page_has_more) return;
    since = page.page_next_since;
  }
}

function stableJsonObject(value) {
  return JSON.stringify(Object.fromEntries(Object.entries(value || {}).sort(([left], [right]) => left.localeCompare(right))));
}

function serverHistoryExportFailure(response) {
  const code = response?.error_code || response?.code || response?.error || 'HISTORY_EXPORT_REQUEST_FAILED';
  const error = failure(typeof code === 'string' ? code : 'HISTORY_EXPORT_REQUEST_FAILED',
    typeof code === 'string' ? code : 'HISTORY_EXPORT_REQUEST_FAILED');
  error.status = response?.status;
  error.body = response?.body;
  return error;
}

async function requestServerHistoryExport(path, { method = 'GET', payload, signal, fetchImpl } = {}) {
  const doFetch = fetchImpl || globalThis.fetch;
  if (typeof doFetch !== 'function') throw failure('HISTORY_EXPORT_UNAVAILABLE', '历史导出服务不可用。');
  const headers = { Accept: 'application/json' };
  if (method !== 'GET') {
    headers['Content-Type'] = 'application/json';
    headers['X-AQN-CSRF'] = globalThis.window?.__AQN_TOKEN || '';
  }
  const response = await doFetch(path, {
    method,
    headers,
    ...(payload === undefined ? {} : { body: JSON.stringify(payload) }),
    ...(signal ? { signal } : {}),
  });
  let body = null;
  try { body = await response.json(); } catch { /* malformed response is rejected below */ }
  if (!response.ok) {
    const error = serverHistoryExportFailure({
      error_code: body?.error_code,
      code: body?.code,
      error: body?.error,
      status: response.status,
      body,
    });
    throw error;
  }
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出响应格式无效。');
  }
  return { body, status: response.status };
}

function validateServerHistoryExportDto(dto, snapshot, format, { prepare = false } = {}) {
  if (!dto || typeof dto !== 'object' || Array.isArray(dto)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出响应格式无效。');
  }
  const stateFields = dto.status === 'READY'
    ? ['byte_count', 'complete', 'record_count', 'sha256']
    : dto.status === 'FAILED' || dto.status === 'CANCELLED'
      ? ['cleanup_status', 'error_code', ...(dto.cleanup_status === 'FAILED' ? ['cleanup_error_code'] : [])]
      : [];
  const expectedFields = [...SERVER_HISTORY_EXPORT_BASE_FIELDS, ...stateFields].sort().join(',');
  if (Object.keys(dto).sort().join(',') !== expectedFields
      || dto.schema !== 'AQN-HISTORY-EXPORT/1'
      || (prepare ? dto.status !== 'PREPARING' : !['PREPARING', 'READY', 'FAILED', 'CANCELLED'].includes(dto.status))
      || dto.format !== format
      || dto.account_id !== snapshot.account_id
      || !dto.filters || typeof dto.filters !== 'object' || Array.isArray(dto.filters)
      || dto.generation !== snapshot.generation
      || dto.through_event_id !== snapshot.through_event_id
      || stableJsonObject(dto.filters) !== stableJsonObject(snapshot.filters)
      || typeof dto.export_id !== 'string'
      || !/^[A-Za-z0-9_-]{16,128}$/.test(dto.export_id)
      || dto.status_url !== '/api/history/export/' + dto.export_id
      || dto.cancel_url !== '/api/history/export/' + dto.export_id + '/cancel'
      || !(dto.download_url === null || dto.download_url === '/api/history/export/' + dto.export_id + '/download')
      || typeof dto.expires_at !== 'string' || !Number.isFinite(Date.parse(dto.expires_at))) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出身份、固定范围或接口路径不一致。');
  }
  const progress = dto.progress;
  if (!progress || typeof progress !== 'object' || Array.isArray(progress)
      || Object.keys(progress).sort().join(',') !== SERVER_HISTORY_EXPORT_PROGRESS_FIELDS
      || !Number.isSafeInteger(progress.pages_read) || progress.pages_read < 0
      || !Number.isSafeInteger(progress.records_written) || progress.records_written < 0
      || progress.records_written > SERVER_HISTORY_EXPORT_MAX_RECORDS
      || !Number.isSafeInteger(progress.bytes_written) || progress.bytes_written < 0
      || progress.bytes_written > SERVER_HISTORY_EXPORT_MAX_BYTES
      || progress.max_records !== SERVER_HISTORY_EXPORT_MAX_RECORDS
      || progress.max_bytes !== SERVER_HISTORY_EXPORT_MAX_BYTES
      || !(progress.total_records === null
        || (Number.isSafeInteger(progress.total_records)
          && progress.total_records >= 0 && progress.total_records <= SERVER_HISTORY_EXPORT_MAX_RECORDS))) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出进度超过容量上限或格式无效。');
  }
  const phaseByStatus = {
    PREPARING: new Set(['READING', 'FINALIZING']),
    READY: new Set(['READY']),
    FAILED: new Set(['FAILED']),
    CANCELLED: new Set(['CANCELLED']),
  };
  if (!phaseByStatus[dto.status]?.has(progress.phase)
      || (progress.total_records !== null && progress.records_written > progress.total_records)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出阶段或计数无效。');
  }
  if (dto.status === 'PREPARING'
      && (dto.download_url !== null || progress.total_records !== null || stateFields.length !== 0)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '未完成的导出不能提供下载文件。');
  }
  if (dto.status === 'READY'
      && (dto.complete !== true
        || !Number.isSafeInteger(dto.record_count) || dto.record_count < 0
        || dto.record_count > SERVER_HISTORY_EXPORT_MAX_RECORDS
        || !Number.isSafeInteger(dto.byte_count) || dto.byte_count < 1
        || dto.byte_count > SERVER_HISTORY_EXPORT_MAX_BYTES
        || dto.progress.total_records !== dto.record_count
        || dto.progress.records_written !== dto.record_count
        || dto.progress.bytes_written !== dto.byte_count
        || typeof dto.sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(dto.sha256)
        || dto.download_url !== '/api/history/export/' + dto.export_id + '/download')) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '就绪文件缺少完整记录、字节数、摘要或下载地址。');
  }
  if ((dto.status === 'FAILED' || dto.status === 'CANCELLED')
      && (dto.download_url !== null
        || typeof dto.error_code !== 'string'
        || !/^[A-Z][A-Z0-9_]{1,95}$/.test(dto.error_code))) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '失败或取消的导出暴露了下载文件或无效错误码。');
  }
  if ((dto.status === 'FAILED' || dto.status === 'CANCELLED')
      && (!['PENDING', 'COMPLETE', 'FAILED'].includes(dto.cleanup_status)
        || (dto.cleanup_status === 'FAILED'
          ? dto.cleanup_error_code !== 'HISTORY_EXPORT_CLEANUP_FAILED'
          : Object.hasOwn(dto, 'cleanup_error_code')))) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端临时文件清理状态无效。');
  }
  if (dto.status === 'CANCELLED' && dto.error_code !== 'HISTORY_EXPORT_CANCELLED') {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '取消响应错误码无效。');
  }
  return dto;
}

function waitForServerHistoryExportPoll(signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(failure('HISTORY_EXPORT_CANCELLED', '已请求取消服务端导出。'));
      return;
    }
    const finish = (callback, value) => {
      globalThis.clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      callback(value);
    };
    const timer = globalThis.setTimeout(() => finish(resolve), SERVER_HISTORY_EXPORT_POLL_MS);
    const abort = () => finish(reject, failure('HISTORY_EXPORT_CANCELLED', '已请求取消服务端导出。'));
    signal?.addEventListener('abort', abort, { once: true });
  });
}

async function waitForServerHistoryExportCleanup(dto, snapshot, format, { fetchImpl, onProgress } = {}) {
  let current = dto;
  const deadline = Date.now() + SERVER_HISTORY_EXPORT_CLEANUP_DEADLINE_MS;
  while (current.cleanup_status === 'PENDING' && Date.now() < deadline) {
    onProgress?.({ phase: 'CLEANUP_PENDING', status: current.status, cleanup_status: current.cleanup_status });
    await waitForServerHistoryExportPoll();
    let polled;
    try {
      polled = await requestServerHistoryExport(current.status_url, { fetchImpl });
    } catch {
      return current;
    }
    const next = validateServerHistoryExportDto(polled.body, snapshot, format);
    if (next.export_id !== current.export_id || next.status !== current.status
        || next.progress.pages_read < current.progress.pages_read
        || next.progress.records_written < current.progress.records_written
        || next.progress.bytes_written < current.progress.bytes_written) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端清理状态的任务身份或进度发生变化。');
    }
    current = next;
  }
  return current;
}

async function serverHistoryExportCancellationError(dto, snapshot, format, { fetchImpl, onProgress } = {}) {
  try {
    const terminal = dto.cleanup_status === 'PENDING'
      ? await waitForServerHistoryExportCleanup(dto, snapshot, format, { fetchImpl, onProgress })
      : dto;
    return confirmedHistoryExportCancellation(terminal);
  } catch (error) {
    return failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端已撤销下载入口，但无法确认部分临时文件清理完成。', {
      cleanup_status: 'PENDING',
      cleanup_error_code: error?.code,
    });
  }
}

function terminalHistoryExportFailure(dto, message) {
  return failure(dto.error_code, message, {
    cleanup_status: dto.cleanup_status,
    cleanup_error_code: dto.cleanup_error_code,
  });
}

function confirmedHistoryExportCancellation(dto) {
  if (dto.cleanup_status === 'COMPLETE') {
    return failure('HISTORY_EXPORT_CANCELLED', '已取消服务端导出并确认部分临时文件已删除。', {
      cleanup_status: 'COMPLETE',
    });
  }
  if (dto.cleanup_status === 'FAILED') {
    return failure('HISTORY_EXPORT_CLEANUP_FAILED', '服务端已取消导出，但未能清理部分临时文件。', {
      cleanup_status: 'FAILED',
      cleanup_error_code: dto.cleanup_error_code,
    });
  }
  return failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端已撤销下载入口，但尚未确认部分临时文件清理完成。', {
    cleanup_status: 'PENDING',
  });
}

function serverHistoryExportReceipt(dto) {
  return {
    schema: dto.schema,
    export_id: dto.export_id,
    format: dto.format,
    account_id: dto.account_id,
    through_event_id: dto.through_event_id,
    record_count: dto.record_count,
    byte_count: dto.byte_count,
    sha256: dto.sha256,
    download_url: dto.download_url,
    expires_at: dto.expires_at,
    complete: true,
  };
}

export async function preparePaperHistoryDownload(
  snapshot,
  format,
  { signal, fetchImpl, onProgress, onJobCreated } = {},
) {
  validateExportSnapshot(snapshot);
  if (!['json', 'csv'].includes(format)) throw failure('HISTORY_EXPORT_FORMAT_INVALID', '历史导出格式无效。');
  const filters = selectFilters(snapshot.filters || {});
  if (stableJsonObject(filters) !== stableJsonObject(snapshot.filters)) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '历史导出筛选条件无效。');
  }
  if (signal?.aborted) {
    throw failure('HISTORY_EXPORT_CANCELLED', '已在创建服务端任务前取消；尚未创建临时导出文件。', {
      server_job_created: false,
      cleanup_status: 'COMPLETE',
    });
  }
  let current = null;
  let lastProgress = null;
  const startedAt = Date.now();
  try {
    const started = await requestServerHistoryExport('/api/history/export', {
      method: 'POST',
      payload: {
        format,
        account_id: snapshot.account_id,
        generation: snapshot.generation,
        through_event_id: snapshot.through_event_id,
        filters,
      },
      signal,
      fetchImpl,
    });
    if (started.status !== 202) throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端未接受完整导出准备请求。');
    current = validateServerHistoryExportDto(started.body, snapshot, format, { prepare: true });
    onJobCreated?.(current.export_id);
    lastProgress = current.progress;
    onProgress?.({ ...current.progress, status: current.status });

    for (;;) {
      throwIfAborted(signal);
      if (Date.now() - startedAt > SERVER_HISTORY_EXPORT_DEADLINE_MS) {
        throw failure('HISTORY_EXPORT_TIMEOUT', '服务端完整导出准备超过 10 分钟期限。');
      }
      await waitForServerHistoryExportPoll(signal);
      const polled = await requestServerHistoryExport(current.status_url, { signal, fetchImpl });
      const next = validateServerHistoryExportDto(polled.body, snapshot, format);
      if (next.export_id !== current.export_id
          || next.progress.pages_read < lastProgress.pages_read
          || next.progress.records_written < lastProgress.records_written
          || next.progress.bytes_written < lastProgress.bytes_written
          || (current.status === 'PREPARING' && next.status === 'PREPARING'
            && current.progress.phase === 'FINALIZING' && next.progress.phase === 'READING')
          || (lastProgress.total_records !== null && next.progress.total_records !== lastProgress.total_records)) {
        throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端导出进度回退或固定身份发生变化。');
      }
      current = next;
      lastProgress = current.progress;
      onProgress?.({ ...current.progress, status: current.status });
      if (current.status === 'READY') return serverHistoryExportReceipt(current);
      if (current.status === 'FAILED') {
        throw terminalHistoryExportFailure(current, '服务端未能生成完整历史文件。');
      }
      if (current.status === 'CANCELLED') {
        throw await serverHistoryExportCancellationError(current, snapshot, format, { fetchImpl, onProgress });
      }
    }
  } catch (error) {
    if (current?.status === 'PREPARING') {
      let cancelResult;
      try {
        cancelResult = await requestServerHistoryExport(current.cancel_url, {
          method: 'POST', payload: {}, fetchImpl,
        });
      } catch (cancelError) {
        try {
          const polled = await requestServerHistoryExport(current.status_url, { fetchImpl });
          const latest = validateServerHistoryExportDto(polled.body, snapshot, format);
          if (latest.status === 'READY') return serverHistoryExportReceipt(latest);
          if (latest.status === 'CANCELLED') {
            throw await serverHistoryExportCancellationError(latest, snapshot, format, { fetchImpl, onProgress });
          }
          if (latest.status === 'FAILED') {
            throw terminalHistoryExportFailure(latest, '服务端未能生成完整历史文件。');
          }
        } catch (statusError) {
          if (statusError?.code !== 'HISTORY_EXPORT_ALREADY_COMPLETE'
              && statusError?.code !== 'HISTORY_EXPORT_CANCELLED'
              && statusError?.code !== 'HISTORY_EXPORT_CLEANUP_FAILED'
              && statusError?.code !== 'HISTORY_EXPORT_CANCEL_UNCONFIRMED'
              && !statusError?.cleanup_status) {
            throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '取消请求后无法确认服务端临时文件状态。', {
              cleanup_status: 'PENDING',
            });
          }
          if (statusError?.code === 'HISTORY_EXPORT_CANCELLED'
              || statusError?.code === 'HISTORY_EXPORT_CLEANUP_FAILED'
              || statusError?.code === 'HISTORY_EXPORT_CANCEL_UNCONFIRMED'
              || statusError?.cleanup_status) {
            throw statusError;
          }
        }
        throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端未确认取消；临时任务将按服务端期限清理。', {
          cleanup_status: 'PENDING',
        });
      }
      const finalState = validateServerHistoryExportDto(cancelResult.body, snapshot, format);
      if (finalState.status === 'READY') return serverHistoryExportReceipt(finalState);
      if (finalState.status === 'FAILED') {
        throw terminalHistoryExportFailure(finalState, '服务端导出失败。');
      }
      if (finalState.status !== 'CANCELLED') {
        throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端未确认取消并清理临时导出文件。');
      }
      const cancellationError = await serverHistoryExportCancellationError(
        finalState, snapshot, format, { fetchImpl, onProgress },
      );
      if (signal?.aborted || cancellationError.code !== 'HISTORY_EXPORT_CANCELLED') throw cancellationError;
    }
    if (signal?.aborted && !current) {
      throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端尚未返回任务编号，无法确认临时导出已取消。');
    }
    throw error;
  }
}

const STRATEGY_MESSAGES_EXPORT_MAX_RECORDS = 100_000;
const STRATEGY_MESSAGES_EXPORT_MAX_BYTES = 64 * 1024 * 1024;
const STRATEGY_MESSAGES_EXPORT_DEADLINE_MS = 10 * 60 * 1000;
const STRATEGY_MESSAGES_EXPORT_BASE_FIELDS = [
  'account_id', 'cancel_url', 'download_url', 'export_id', 'export_kind', 'expires_at',
  'filters', 'format', 'progress', 'schema', 'status', 'status_url', 'through_sequence',
];
const CLOSE_AVAILABLE_EXPORT_SCOPE_FIELDS = [
  'archive_ref', 'source', 'financial_state_scope', 'verification_status',
  'session_id', 'through', 'verification_reasons',
];

function strategyMessagesExportFilters(accountId, input) {
  if (typeof accountId !== 'string' || !accountId || accountId.length > 256
      || !input || typeof input !== 'object' || Array.isArray(input)
      || Object.keys(input).some((key) => !['session_id', 'channel'].includes(key))
      || (Object.hasOwn(input, 'session_id') && typeof input.session_id !== 'string')) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '策略讨论导出账户或筛选条件无效。');
  }
  const sessionId = typeof input.session_id === 'string' ? input.session_id.trim() : '*';
  if (!sessionId || sessionId.length > 128 || /[\u0000-\u001f]/.test(sessionId)) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '策略讨论导出会话筛选无效。');
  }
  const filters = { session_id: sessionId };
  if (Object.hasOwn(input, 'channel') && input.channel !== '') {
    if (typeof input.channel !== 'string' || input.channel.length > 64
        || !input.channel.trim() || /[\u0000-\u001f]/.test(input.channel)) {
      throw failure('HISTORY_EXPORT_SCOPE_INVALID', '策略讨论导出频道筛选无效。');
    }
    filters.channel = input.channel.trim();
  }
  return filters;
}

function validateRecordExportDto(dto, request, format, {
  prepare = false, expectedThroughSequence = null,
} = {}) {
  const archives = request.exportKind === 'research_archives';
  const closePlans = request.exportKind === 'close_available_plans';
  const hasSequence = !archives && !closePlans;
  if (!dto || typeof dto !== 'object' || Array.isArray(dto)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出响应格式无效。');
  }
  const stateFields = dto.status === 'READY'
    ? ['byte_count', 'complete', 'record_count', 'sha256']
    : dto.status === 'FAILED' || dto.status === 'CANCELLED'
      ? ['cleanup_status', 'error_code', ...(dto.cleanup_status === 'FAILED' ? ['cleanup_error_code'] : [])]
      : dto.status === 'EXPIRED'
        ? ['cleanup_status', ...(dto.cleanup_status === 'FAILED' ? ['cleanup_error_code'] : [])]
        : [];
  const snapshotFields = ['snapshot_id', 'snapshot_digest', 'snapshot_record_count'];
  const baseFields = closePlans
    ? STRATEGY_MESSAGES_EXPORT_BASE_FIELDS.filter(key => key !== 'through_sequence').concat(CLOSE_AVAILABLE_EXPORT_SCOPE_FIELDS)
    : archives
    ? STRATEGY_MESSAGES_EXPORT_BASE_FIELDS.filter(key => key !== 'through_sequence')
      .concat(snapshotFields.filter(key => Object.hasOwn(dto, key)))
    : STRATEGY_MESSAGES_EXPORT_BASE_FIELDS;
  const expectedFields = [...baseFields, ...stateFields].sort().join(',');
  const filters = request.filters;
  if (Object.keys(dto).sort().join(',') !== expectedFields
      || dto.schema !== 'AQN-HISTORY-EXPORT/1'
      || dto.export_kind !== (request.exportKind || 'strategy_messages')
      || (prepare ? dto.status !== 'PREPARING'
        : !['PREPARING', 'READY', 'FAILED', 'CANCELLED', 'EXPIRED'].includes(dto.status))
      || dto.format !== format
      || dto.account_id !== request.accountId
      || !dto.filters || typeof dto.filters !== 'object' || Array.isArray(dto.filters)
      || stableJsonObject(dto.filters) !== stableJsonObject(filters)
      || typeof dto.export_id !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(dto.export_id)
      || dto.status_url !== `/api/history/export/${dto.export_id}`
      || dto.cancel_url !== `/api/history/export/${dto.export_id}/cancel`
      || !(dto.download_url === null || dto.download_url === `/api/history/export/${dto.export_id}/download`)
      || typeof dto.expires_at !== 'string' || !Number.isFinite(Date.parse(dto.expires_at))
      || (hasSequence && !(dto.through_sequence === null
        || (Number.isSafeInteger(dto.through_sequence) && dto.through_sequence >= 0))
      ) || (hasSequence && expectedThroughSequence !== null && dto.through_sequence !== expectedThroughSequence)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出账户、筛选范围、序号或接口路径不一致。');
  }
  const progress = dto.progress;
  // Archive files wrap a bounded source snapshot. CSV escaping has a larger
  // output allowance; the server narrows it once the fixed snapshot is ready.
  const maxBytes = archives
    ? (format === 'json' ? STRATEGY_MESSAGES_EXPORT_MAX_BYTES + STRATEGY_MESSAGES_EXPORT_MAX_RECORDS + 4096
      : 2 * STRATEGY_MESSAGES_EXPORT_MAX_BYTES + 128 * STRATEGY_MESSAGES_EXPORT_MAX_RECORDS + 4096)
    : STRATEGY_MESSAGES_EXPORT_MAX_BYTES;
  if (!progress || typeof progress !== 'object' || Array.isArray(progress)
      || Object.keys(progress).sort().join(',') !== SERVER_HISTORY_EXPORT_PROGRESS_FIELDS
      || !Number.isSafeInteger(progress.pages_read) || progress.pages_read < 0
      || !Number.isSafeInteger(progress.records_written) || progress.records_written < 0
      || progress.records_written > STRATEGY_MESSAGES_EXPORT_MAX_RECORDS
      || !Number.isSafeInteger(progress.bytes_written) || progress.bytes_written < 0
      || progress.bytes_written > progress.max_bytes
      || progress.max_records !== STRATEGY_MESSAGES_EXPORT_MAX_RECORDS
      || (archives ? !Number.isSafeInteger(progress.max_bytes) || progress.max_bytes < 1 || progress.max_bytes > maxBytes
        : progress.max_bytes !== maxBytes)
      || !(progress.total_records === null
        || (Number.isSafeInteger(progress.total_records)
          && progress.total_records >= 0 && progress.total_records <= STRATEGY_MESSAGES_EXPORT_MAX_RECORDS))) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出进度格式或容量上限无效。');
  }
  const phaseByStatus = {
    PREPARING: new Set(archives ? ['READING', 'SNAPSHOTTING', 'SNAPSHOT_READY', 'FINALIZING'] : ['READING', 'FINALIZING']),
    READY: new Set(['READY']),
    FAILED: new Set(['FAILED']),
    CANCELLED: new Set(['CANCELLED']),
    EXPIRED: new Set(['EXPIRED']),
  };
  if (!phaseByStatus[dto.status]?.has(progress.phase)
      || (progress.total_records !== null && progress.records_written > progress.total_records)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出阶段或记录计数无效。');
  }
  if (dto.status === 'PREPARING'
      && (dto.download_url !== null || progress.total_records !== null || stateFields.length !== 0)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '未完成的档案导出不能提供下载文件。');
  }
  if (dto.status === 'READY'
      && ((hasSequence && dto.through_sequence === null) || dto.complete !== true
        || !Number.isSafeInteger(dto.record_count) || dto.record_count < 0
        || dto.record_count > STRATEGY_MESSAGES_EXPORT_MAX_RECORDS
        || !Number.isSafeInteger(dto.byte_count) || dto.byte_count < 1
        || dto.byte_count > progress.max_bytes
        || progress.total_records !== dto.record_count
        || progress.records_written !== dto.record_count
        || progress.bytes_written !== dto.byte_count
        || typeof dto.sha256 !== 'string' || !/^[0-9a-f]{64}$/.test(dto.sha256)
        || dto.download_url !== `/api/history/export/${dto.export_id}/download`)) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '完整档案文件缺少记录、字节数、摘要或下载地址。');
  }
  if (dto.status === 'FAILED' || dto.status === 'CANCELLED') {
    if (dto.download_url !== null || typeof dto.error_code !== 'string'
        || !/^[A-Z][A-Z0-9_]{1,95}$/.test(dto.error_code)) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '失败或取消的档案导出暴露下载文件或错误码无效。');
    }
  }
  if (dto.status === 'CANCELLED' && dto.error_code !== 'HISTORY_EXPORT_CANCELLED') {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出取消错误码无效。');
  }
  if (dto.status === 'FAILED' || dto.status === 'CANCELLED' || dto.status === 'EXPIRED') {
    if (!['PENDING', 'COMPLETE', 'FAILED'].includes(dto.cleanup_status)
        || (dto.cleanup_status === 'FAILED'
          ? dto.cleanup_error_code !== 'HISTORY_EXPORT_CLEANUP_FAILED'
          : Object.hasOwn(dto, 'cleanup_error_code'))) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出临时文件清理状态无效。');
    }
  }
  if (archives) {
    const hasSnapshot = snapshotFields.some(key => Object.hasOwn(dto, key));
    if ((hasSnapshot && (typeof dto.snapshot_id !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(dto.snapshot_id)
        || typeof dto.snapshot_digest !== 'string' || !/^[0-9a-f]{64}$/.test(dto.snapshot_digest)
        || !Number.isSafeInteger(dto.snapshot_record_count) || dto.snapshot_record_count < 0
        || dto.snapshot_record_count > STRATEGY_MESSAGES_EXPORT_MAX_RECORDS
        || progress.records_written > dto.snapshot_record_count))
        || (dto.status === 'READY' && (!hasSnapshot || dto.record_count !== dto.snapshot_record_count))
        || (request.snapshot && snapshotFields.some(key => dto[key] !== request.snapshot[key]))) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '研究档案固定快照、摘要或完整记录数发生变化。');
    }
    if (hasSnapshot) request.snapshot = Object.fromEntries(snapshotFields.map(key => [key, dto[key]]));
  }
  if (closePlans) {
    if (dto.archive_ref !== filters.archive_ref || dto.source !== 'ARCHIVED_SESSION'
        || dto.financial_state_scope !== 'ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN'
        || dto.verification_status !== 'UNVERIFIED' || !archiveReasons(dto.verification_reasons)) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '归档计划导出的定位或未验证范围不一致。');
    }
    const bound = dto.session_id !== null || dto.through !== null || dto.verification_reasons.length > 0;
    if ((bound && (!closeKey(dto.session_id) || !dto.through || typeof dto.through !== 'object'
        || Object.keys(dto.through).sort().join(',') !== 'digest,sequence' || !closeQuantity(dto.through.sequence)
        || !(dto.through.sequence === 0 ? dto.through.digest === 'GENESIS' : closeDigest(dto.through.digest))
        || !archiveUnverifiedReasons(dto.verification_reasons)))
        || (dto.status === 'READY' && !bound)
        || (request.archiveBinding && CLOSE_AVAILABLE_EXPORT_SCOPE_FIELDS.some((key) =>
          (key === 'through' ? stableJsonObject(dto[key]) !== stableJsonObject(request.archiveBinding[key])
            : JSON.stringify(dto[key]) !== JSON.stringify(request.archiveBinding[key]))))) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '归档计划导出的原会话、固定截点或未验证原因发生变化。');
    }
    if (bound) request.archiveBinding = structuredClone(Object.fromEntries(
      CLOSE_AVAILABLE_EXPORT_SCOPE_FIELDS.map((key) => [key, dto[key]]),
    ));
  }
  return dto;
}

function recordExportReceipt(dto) {
  return {
    export_kind: dto.export_kind,
    export_id: dto.export_id,
    account_id: dto.account_id,
    filters: { ...dto.filters },
    format: dto.format,
    ...(dto.export_kind === 'research_archives'
      ? { snapshot_id: dto.snapshot_id, snapshot_digest: dto.snapshot_digest, snapshot_record_count: dto.snapshot_record_count }
      : dto.export_kind === 'close_available_plans'
        ? structuredClone(Object.fromEntries(CLOSE_AVAILABLE_EXPORT_SCOPE_FIELDS.map((key) => [key, dto[key]])))
        : { through_sequence: dto.through_sequence }),
    record_count: dto.record_count,
    byte_count: dto.byte_count,
    sha256: dto.sha256,
    download_url: dto.download_url,
    expires_at: dto.expires_at,
    complete: dto.complete,
  };
}

function terminalRecordExportFailure(dto) {
  const code = dto.status === 'EXPIRED' ? 'HISTORY_EXPORT_EXPIRED' : dto.error_code;
  const message = dto.status === 'EXPIRED'
    ? '服务端完整档案导出文件已过期。'
    : dto.status === 'FAILED'
      ? '服务端未能生成完整档案导出文件。'
      : '服务端档案导出已取消。';
  return failure(code, message, {
    cleanup_status: dto.cleanup_status,
    cleanup_error_code: dto.cleanup_error_code,
  });
}

async function waitForRecordExportCleanup(dto, request, format, { fetchImpl, onProgress } = {}) {
  let current = dto;
  const deadline = Date.now() + SERVER_HISTORY_EXPORT_CLEANUP_DEADLINE_MS;
  while (current.cleanup_status === 'PENDING' && Date.now() < deadline) {
    onProgress?.({ phase: 'CLEANUP_PENDING', status: current.status, cleanup_status: current.cleanup_status });
    await waitForServerHistoryExportPoll();
    let polled;
    try {
      polled = await requestServerHistoryExport(current.status_url, { fetchImpl });
    } catch {
      return current;
    }
    const next = validateRecordExportDto(polled.body, request, format, {
      expectedThroughSequence: current.through_sequence,
    });
    if (next.export_id !== current.export_id || next.status !== current.status
        || next.progress.pages_read < current.progress.pages_read
        || next.progress.records_written < current.progress.records_written
        || next.progress.bytes_written < current.progress.bytes_written) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出清理状态的任务身份或进度发生变化。');
    }
    current = next;
  }
  return current;
}

async function recordExportCancellationError(dto, request, format, options = {}) {
  try {
    const terminal = dto.cleanup_status === 'PENDING'
      ? await waitForRecordExportCleanup(dto, request, format, options)
      : dto;
    if (terminal.cleanup_status === 'COMPLETE') {
      return failure('HISTORY_EXPORT_CANCELLED', '已取消完整档案导出并确认临时文件已删除。', { cleanup_status: 'COMPLETE' });
    }
    if (terminal.cleanup_status === 'FAILED') {
      return failure('HISTORY_EXPORT_CLEANUP_FAILED', '服务端已取消档案导出，但未能清理部分临时文件。', {
        cleanup_status: 'FAILED', cleanup_error_code: terminal.cleanup_error_code,
      });
    }
    return failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端已撤销下载入口，但尚未确认档案导出临时文件清理完成。', {
      cleanup_status: 'PENDING',
    });
  } catch (error) {
    return failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端已撤销下载入口，但无法确认档案导出临时文件清理完成。', {
      cleanup_status: 'PENDING', cleanup_error_code: error?.code,
    });
  }
}

export async function prepareStrategyMessagesDownload(
  accountId,
  filters,
  format,
  { signal, fetchImpl, onProgress, onJobCreated } = {},
) {
  if (!['json', 'csv'].includes(format)) {
    throw failure('HISTORY_EXPORT_FORMAT_INVALID', '策略讨论导出格式无效。');
  }
  const selectedFilters = strategyMessagesExportFilters(accountId, filters);
  const request = { accountId, filters: selectedFilters };
  const payload = {
    export_kind: 'strategy_messages', format, account_id: accountId,
    session_id: selectedFilters.session_id,
    ...(selectedFilters.channel ? { channel: selectedFilters.channel } : {}),
  };
  return prepareRecordDownload(request, payload, format, { signal, fetchImpl, onProgress, onJobCreated });
}

export async function prepareResearchArchivesDownload(accountId, archiveQuery, format, options = {}) {
  if (typeof accountId !== 'string' || !accountId || accountId.length > 256
      || typeof archiveQuery !== 'string' || /[\u0000-\u001f\u007f-\u009f]/.test(archiveQuery)) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '研究档案导出账户或查询条件无效。');
  }
  const query = archiveQuery.normalize('NFC').trim();
  if (Array.from(query).length > 128) throw failure('HISTORY_EXPORT_SCOPE_INVALID', '档案查询最多 128 个字符。');
  if (!['json', 'csv'].includes(format)) throw failure('HISTORY_EXPORT_FORMAT_INVALID', '研究档案导出格式无效。');
  const request = { accountId, filters: { archive_query: query }, exportKind: 'research_archives' };
  return prepareRecordDownload(request,
    { export_kind: request.exportKind, account_id: accountId, archive_query: query, format }, format, options);
}

export async function refreshResearchArchivesDownload(receipt, { fetchImpl } = {}) {
  if (receipt?.export_kind !== 'research_archives' || !/^[A-Za-z0-9_-]{43}$/.test(receipt.export_id || '')) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '研究档案下载凭据无效。');
  }
  const response = await requestServerHistoryExport(`/api/history/export/${receipt.export_id}`, { fetchImpl });
  const dto = validateRecordExportDto(response.body, {
    accountId: receipt.account_id, filters: receipt.filters, exportKind: receipt.export_kind,
    snapshot: { snapshot_id: receipt.snapshot_id, snapshot_digest: receipt.snapshot_digest,
      snapshot_record_count: receipt.snapshot_record_count },
  }, receipt.format);
  if (dto.export_id !== receipt.export_id || dto.status !== 'READY') {
    throw terminalRecordExportFailure(dto);
  }
  return recordExportReceipt(dto);
}

export async function prepareCloseAvailablePlansDownload(accountId, archiveRef, format, options = {}) {
  if (!closeKey(accountId) || !archiveToken(archiveRef)) {
    throw failure('HISTORY_EXPORT_SCOPE_INVALID', '归档计划导出账户或定位无效。');
  }
  if (!['json', 'csv'].includes(format)) throw failure('HISTORY_EXPORT_FORMAT_INVALID', '归档计划仅支持完整 JSON 或 CSV 导出。');
  const request = { accountId, filters: { archive_ref: archiveRef }, exportKind: 'close_available_plans' };
  return prepareRecordDownload(request, {
    export_kind: request.exportKind, format, account_id: accountId, archive_ref: archiveRef,
  }, format, options);
}

export async function refreshCloseAvailablePlansDownload(receipt, { fetchImpl } = {}) {
  if (receipt?.export_kind !== 'close_available_plans' || !/^[A-Za-z0-9_-]{43}$/.test(receipt.export_id || '')
      || !closeKey(receipt.account_id) || !archiveToken(receipt.archive_ref)
      || !['json', 'csv'].includes(receipt.format)
      || !receipt.filters || Object.keys(receipt.filters).join(',') !== 'archive_ref'
      || receipt.filters.archive_ref !== receipt.archive_ref) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '归档计划下载凭据无效。');
  }
  const request = { accountId: receipt.account_id, filters: { ...receipt.filters }, exportKind: receipt.export_kind };
  // Reuse the READY DTO checks for the saved receipt before trusting its scope.
  validateRecordExportDto({ ...receipt, schema: 'AQN-HISTORY-EXPORT/1', status: 'READY',
    status_url: `/api/history/export/${receipt.export_id}`, cancel_url: `/api/history/export/${receipt.export_id}/cancel`,
    progress: { phase: 'READY', pages_read: 0, records_written: receipt.record_count, bytes_written: receipt.byte_count,
      total_records: receipt.record_count, max_records: STRATEGY_MESSAGES_EXPORT_MAX_RECORDS, max_bytes: STRATEGY_MESSAGES_EXPORT_MAX_BYTES },
  }, request, receipt.format);
  const response = await requestServerHistoryExport(`/api/history/export/${receipt.export_id}`, { fetchImpl });
  const dto = validateRecordExportDto(response.body, request, receipt.format);
  if (dto.export_id !== receipt.export_id) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '归档计划下载任务身份发生变化。');
  }
  if (dto.status !== 'READY') {
    if (dto.status === 'PREPARING') throw failure('HISTORY_EXPORT_NOT_READY', '归档计划导出尚未完成，不能下载。');
    throw terminalRecordExportFailure(dto);
  }
  if (['record_count', 'byte_count', 'sha256', 'download_url', 'expires_at'].some((key) => dto[key] !== receipt[key])) {
    throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '归档计划完整文件的摘要、数量或有效期发生变化。');
  }
  return recordExportReceipt(dto);
}

// Retained-discussion, research-archive and archived-plan files use the original server
// export lifecycle, including cancellation races and temporary-file cleanup.
async function prepareRecordDownload(request, payload, format, { signal, fetchImpl, onProgress, onJobCreated } = {}) {
  if (signal?.aborted) {
    throw failure('HISTORY_EXPORT_CANCELLED', '已在创建服务端档案任务前取消；尚未创建临时文件。', {
      server_job_created: false, cleanup_status: 'COMPLETE',
    });
  }
  let current = null;
  let fixedThroughSequence = null;
  let startedAt = Date.now();
  try {
    const started = await requestServerHistoryExport('/api/history/export', {
      method: 'POST', payload, signal, fetchImpl,
    });
    if (started.status !== 202) {
      throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '服务端未接受完整档案导出准备请求。');
    }
    current = validateRecordExportDto(started.body, request, format, { prepare: true });
    fixedThroughSequence = current.through_sequence;
    onJobCreated?.(current.export_id);
    let lastProgress = current.progress;
    onProgress?.({ ...current.progress, status: current.status, export_kind: current.export_kind,
      through_sequence: current.through_sequence });

    for (;;) {
      if (signal?.aborted) throw failure('HISTORY_EXPORT_CANCELLED', '已请求取消完整档案导出。');
      if (Date.now() - startedAt > STRATEGY_MESSAGES_EXPORT_DEADLINE_MS) {
        throw failure('HISTORY_EXPORT_TIMEOUT', '服务端完整档案导出超过 10 分钟期限。');
      }
      await waitForServerHistoryExportPoll(signal);
      const polled = await requestServerHistoryExport(current.status_url, { signal, fetchImpl });
      const next = validateRecordExportDto(polled.body, request, format, {
        expectedThroughSequence: fixedThroughSequence,
      });
      if (next.export_id !== current.export_id
          || next.progress.pages_read < lastProgress.pages_read
          || next.progress.records_written < lastProgress.records_written
          || next.progress.bytes_written < lastProgress.bytes_written
          || (current.status === 'PREPARING' && next.status === 'PREPARING'
            && current.progress.phase === 'FINALIZING' && next.progress.phase === 'READING')
          || (lastProgress.total_records !== null && next.progress.total_records !== lastProgress.total_records)) {
        throw failure('HISTORY_EXPORT_RESPONSE_INVALID', '档案导出进度回退或固定身份发生变化。');
      }
      current = next;
      fixedThroughSequence = current.through_sequence ?? fixedThroughSequence;
      lastProgress = current.progress;
      onProgress?.({ ...current.progress, status: current.status, export_kind: current.export_kind,
        through_sequence: current.through_sequence });
      if (current.status === 'READY') return recordExportReceipt(current);
      if (current.status === 'FAILED' || current.status === 'EXPIRED') {
        throw terminalRecordExportFailure(current);
      }
      if (current.status === 'CANCELLED') {
        throw await recordExportCancellationError(current, request, format, { fetchImpl, onProgress });
      }
    }
  } catch (error) {
    if (current?.status === 'PREPARING') {
      let finalState = null;
      try {
        const cancelled = await requestServerHistoryExport(current.cancel_url, {
          method: 'POST', payload: {}, fetchImpl,
        });
        finalState = validateRecordExportDto(cancelled.body, request, format, {
          expectedThroughSequence: fixedThroughSequence,
        });
      } catch (cancelError) {
        if (cancelError?.code === 'HISTORY_EXPORT_ALREADY_COMPLETE') {
          try {
            const polled = await requestServerHistoryExport(current.status_url, { fetchImpl });
            finalState = validateRecordExportDto(polled.body, request, format, {
              expectedThroughSequence: fixedThroughSequence,
            });
          } catch { /* retain unconfirmed cancellation below */ }
        }
      }
      if (request.exportKind === 'close_available_plans' && finalState && finalState.export_id !== current.export_id) {
        throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '归档计划导出取消复核返回了不同任务，未开放下载。', {
          cleanup_status: 'PENDING',
        });
      }
      if (finalState?.status === 'READY') return recordExportReceipt(finalState);
      if (finalState?.status === 'FAILED' || finalState?.status === 'EXPIRED') {
        throw terminalRecordExportFailure(finalState);
      }
      if (finalState?.status === 'CANCELLED') {
        throw await recordExportCancellationError(finalState, request, format, { fetchImpl, onProgress });
      }
      throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '服务端未确认取消档案导出；没有开放下载，临时任务会按服务端期限清理。', {
        cleanup_status: 'PENDING',
      });
    }
    if (signal?.aborted && !current) {
      throw failure('HISTORY_EXPORT_CANCEL_UNCONFIRMED', '取消时尚未取得服务端任务编号，无法确认临时导出已清理。', {
        cleanup_status: 'PENDING',
      });
    }
    throw error;
  }
}

export const LOCAL_ARCHIVE_STORAGE_WARNING = '明文档案，仅保存到自己控制的安全本地介质。';

export async function exportPaperHistory(
  snapshot,
  format,
  { signal, fetchImpl, saveFilePicker, onProgress } = {},
) {
  validateExportSnapshot(snapshot);
  if (!['json', 'csv'].includes(format)) throw failure('HISTORY_EXPORT_FORMAT_INVALID', '历史导出格式无效。');
  const picker = saveFilePicker || globalThis.window?.showSaveFilePicker;
  if (typeof picker !== 'function') {
    throw failure('HISTORY_STREAM_EXPORT_UNAVAILABLE', '当前浏览器不支持有界内存文件导出；未创建不完整文件。');
  }
  throwIfAborted(signal);
  const mime = format === 'json' ? 'application/json' : 'text/csv';
  const extension = format === 'json' ? 'json' : 'csv';
  const handle = await picker.call(globalThis.window, {
    suggestedName: `aqn-event-history-${snapshot.through_event_id}.${extension}`,
    types: [{ description: `${format.toUpperCase()} · ${LOCAL_ARCHIVE_STORAGE_WARNING}`, accept: { [mime]: [`.${extension}`] } }],
  });
  throwIfAborted(signal);
  const writable = await handle.createWritable();
  let committed = false;
  try {
    let totalRecords = 0;
    let countPages = 0;
    if (format === 'json') {
      for await (const page of fixedRangePages(snapshot, { fetchImpl, signal, onProgress: (progress) => {
        countPages = progress.pages;
        totalRecords = progress.records;
        onProgress?.({ ...progress, phase: 'COUNTING' });
      } })) {
        if (!page.events.length && page.page_has_more) {
          throw failure('HISTORY_RESPONSE_INVALID', '历史导出遇到空的非终页。');
        }
      }
      throwIfAborted(signal);
      const metadata = {
        schema: snapshot.schema,
        account_id: snapshot.account_id,
        execution_authority: false,
        scope: 'SOURCE_EVENT_VIEW',
        queried_at: snapshot.queried_at,
        filters: snapshot.filters,
        through_event_id: snapshot.through_event_id,
        generation: snapshot.generation,
        source_projection: snapshot.source_projection,
        record_count: totalRecords,
      };
      await writable.write(JSON.stringify(metadata).slice(0, -1) + ',"events":[');
      let written = 0;
      let writtenPages = 0;
      for await (const page of fixedRangePages(snapshot, { fetchImpl, signal, onProgress: (progress) => {
        writtenPages = progress.pages;
        onProgress?.({ ...progress, phase: 'WRITING', total_records: totalRecords, count_pages: countPages });
      } })) {
        for (const event of page.events) {
          throwIfAborted(signal);
          if (written) await writable.write(',');
          await writable.write(JSON.stringify(event));
          written += 1;
        }
      }
      if (written !== totalRecords || writtenPages !== countPages) {
        throw failure('HISTORY_EXPORT_SCOPE_CHANGED', '固定范围页数或记录数在导出期间变化；已取消文件提交。');
      }
      await writable.write(']}');
    } else {
      await writable.write('\uFEFF' + historyCsvHeader() + '\r\n');
      for await (const page of fixedRangePages(snapshot, { fetchImpl, signal, onProgress: (progress) => {
        totalRecords = progress.records;
        onProgress?.({ ...progress, phase: 'WRITING', total_records: null });
      } })) {
        for (const event of page.events) {
          throwIfAborted(signal);
          await writable.write(historyCsvRow(event) + '\r\n');
        }
      }
    }
    throwIfAborted(signal);
    onProgress?.({ phase: 'FINALIZING', pages: format === 'json' ? countPages : undefined,
      records: totalRecords, total_records: format === 'json' ? totalRecords : null });
    await writable.close();
    committed = true;
    return { format, account_id: snapshot.account_id, through_event_id: snapshot.through_event_id,
      record_count: totalRecords, complete: true };
  } catch (error) {
    if (!committed && typeof writable.abort === 'function') {
      try { await writable.abort(error); } catch { /* preserve the original failure */ }
    }
    throw error;
  }
}

export class PaperHistoryQuery {
  constructor(onChange, fetchImpl) {
    this.onChange = onChange;
    this.fetchImpl = fetchImpl;
    this.serial = 0;
    this.controller = null;
    this.accountId = null;
    this.expectedProjectionStatus = null;
    this.result = null;
    this.error = null;
    this.loading = false;
    this.filters = {};
    this.cut = null;
    this.pageStarts = [0];
    this.windowStartPageIndex = 0;
    this.pageIndex = 0;
  }

  _resetPageWindow() {
    this.pageStarts = [0];
    this.windowStartPageIndex = 0;
    this.pageIndex = 0;
  }

  _rememberPageStart(since, pageIndex) {
    if (pageIndex === 0) {
      this._resetPageWindow();
      return;
    }
    const offset = pageIndex - this.windowStartPageIndex;
    if (offset >= 0 && offset < this.pageStarts.length) {
      if (this.pageStarts[offset] !== since) {
        throw failure('HISTORY_CURSOR_WINDOW_CHANGED', '固定查询范围返回了不同的历史页游标；请重新查询。');
      }
      this.pageStarts = this.pageStarts.slice(0, offset + 1);
      return;
    }
    if (offset !== this.pageStarts.length) {
      throw failure('HISTORY_CURSOR_WINDOW_INVALID', '目标历史页已超出保留游标窗口；请返回首页重新遍历。');
    }
    this.pageStarts.push(since);
    if (this.pageStarts.length > HISTORY_CURSOR_WINDOW_PAGES) {
      this.pageStarts.shift();
      this.windowStartPageIndex += 1;
    }
  }

  _pageNavigation(pageIndex) {
    return {
      has_previous: pageIndex > this.windowStartPageIndex,
      has_earlier_pages: this.windowStartPageIndex > 0,
    };
  }

  _abort() {
    this.serial += 1;
    this.controller?.abort();
    this.controller = null;
    this.loading = false;
  }

  setAccount(accountId, expectedProjectionStatus = null) {
    if (accountId === this.accountId && expectedProjectionStatus === this.expectedProjectionStatus) return;
    this._abort();
    this.accountId = accountId;
    this.expectedProjectionStatus = expectedProjectionStatus;
    this.result = null;
    this.error = null;
    this.filters = {};
    this.cut = null;
    this._resetPageWindow();
    this.onChange(this);
  }

  async query(filters) {
    this._abort();
    const serial = ++this.serial;
    this.controller = new AbortController();
    const controller = this.controller;
    this.filters = { ...filters };
    this.cut = null;
    this._resetPageWindow();
    this.result = null;
    this.error = null;
    this.loading = true;
    this.onChange(this);
    try {
      const result = await queryPaperHistoryPage(this.accountId, this.filters, {
        expectedProjectionStatus: this.expectedProjectionStatus,
        fetchImpl: this.fetchImpl, signal: controller.signal,
      });
      if (serial === this.serial) {
        this.result = { ...result, page_index: 0, ...this._pageNavigation(0) };
        this.filters = result.filters;
        this.cut = {
          accountId: result.account_id,
          filters: result.filters,
          through: result.through_event_id,
          generation: result.generation,
          sourceProjection: result.source_projection,
          expectedProjectionStatus: this.expectedProjectionStatus,
          queriedAt: result.queried_at,
        };
      }
    } catch (error) {
      if (serial === this.serial) this.error = error;
    } finally {
      if (serial === this.serial) {
        this.loading = false;
        this.controller = null;
        this.onChange(this);
      }
    }
  }

  async _loadPage(since, pageIndex) {
    if (this.loading || !this.cut) return;
    const serial = ++this.serial;
    this.controller = new AbortController();
    const controller = this.controller;
    this.error = null;
    this.loading = true;
    this.onChange(this);
    try {
      const page = await queryPaperHistoryPage(this.cut.accountId, this.cut.filters, {
        since,
        through: this.cut.through,
        generation: this.cut.generation,
        expectedProjectionStatus: this.cut.expectedProjectionStatus,
        fetchImpl: this.fetchImpl,
        signal: controller.signal,
      });
      if (serial === this.serial) {
        this._rememberPageStart(since, pageIndex);
        this.pageIndex = pageIndex;
        this.result = {
          ...page,
          queried_at: this.cut.queriedAt,
          source_projection: this.cut.sourceProjection,
          page_index: pageIndex,
          ...this._pageNavigation(pageIndex),
        };
      }
    } catch (error) {
      if (serial === this.serial) {
        this.error = error;
        if (error?.code === 'HISTORY_SCOPE_CHANGED' || error?.code === 'HISTORY_SOURCE_CATCHUP_PENDING') {
          this.result = null;
          this.cut = null;
          this._resetPageWindow();
        }
      }
    } finally {
      if (serial === this.serial) {
        this.loading = false;
        this.controller = null;
        this.onChange(this);
      }
    }
  }

  async nextPage() {
    if (this.loading || !this.result?.page_has_more
        || !Number.isSafeInteger(this.result.page_next_since)) return;
    const since = this.result.page_next_since;
    await this._loadPage(since, this.pageIndex + 1);
  }

  async previousPage() {
    if (this.loading || this.pageIndex <= this.windowStartPageIndex || !this.cut) return;
    const previousIndex = this.pageIndex - 1;
    const since = this.pageStarts[previousIndex - this.windowStartPageIndex];
    if (!Number.isSafeInteger(since)) return;
    await this._loadPage(since, previousIndex);
  }

  async returnToFirstPage() {
    if (this.loading || !this.cut || this.pageIndex === 0) return;
    await this._loadPage(0, 0);
  }

  cancelQuery() {
    if (!this.loading) return;
    this._abort();
    this.result = null;
    this.cut = null;
    this._resetPageWindow();
    this.error = failure('HISTORY_QUERY_CANCELLED', '历史查询已取消；没有可导出的完整结果。');
    this.onChange(this);
  }
}
