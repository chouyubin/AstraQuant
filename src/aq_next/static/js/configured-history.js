import { post as apiPost } from './api.js';

const SUPPORTED_HISTORY_PROVIDERS = new Set(['TUSHARE', 'IFIND', 'HITHINK_FINANCE_API', 'EFINANCE', 'AKSHARE', 'BAOSTOCK']);
const FREE_HISTORY_PROVIDERS = new Set(['EFINANCE', 'AKSHARE', 'BAOSTOCK']);
export const CONFIGURED_HISTORY_TIMEOUT_MS = 90_000;

function isRecord(value) {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function text(value, limit = 256) {
  if (typeof value !== 'string') return '';
  return Array.from(value.trim()).slice(0, limit).join('');
}

function safeCode(value) {
  return typeof value === 'string' && /^[A-Z0-9][A-Z0-9_.:-]{0,127}$/.test(value)
    ? value : '';
}

function safeIdentity(value) {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9@._:-]{0,127}$/.test(value)
    ? value : '';
}

function sourceRevision(source) {
  const status = source?.source_revision_status;
  const revision = source?.source_revision;
  if (status === 'TRACKED' && typeof revision === 'string' && /^dsr_[0-9a-f]{32}$/.test(revision)) {
    return {status, revision};
  }
  if (['LEGACY_UNTRACKED', 'EXTERNAL_ENV_UNTRACKED', 'UNSAVED', 'STORAGE_INVALID'].includes(status)
      && revision === null) return {status, revision: null};
  return {status: 'UNVERIFIED', revision: null};
}

function sourceSignature(source) {
  return source ? JSON.stringify([
    source.provider_id, source.base_url, source.auth_mode, source.connection_mode,
    source.credential_configured, source.configuration_error, source.history_protocol,
    source.history_protocols, sourceRevision(source),
  ]) : '';
}

function hasSavedCredential(source) {
  const configured = source?.credential_configured;
  return isRecord(configured) && Object.values(configured).some((value) => value === true);
}

function eligibleSources(records) {
  if (!Array.isArray(records)) return [];
  return records.filter((source) => {
    if (!isRecord(source) || !SUPPORTED_HISTORY_PROVIDERS.has(source.provider_id)
        || source.configuration_error) return false;
    if (FREE_HISTORY_PROVIDERS.has(source.provider_id)) {
      const expectedMode = source.provider_id === 'EFINANCE' ? 'http' : 'sdk';
      return source.connection_mode === expectedMode && source.auth_mode === 'none';
    }
    return source.connection_mode === 'http' && hasSavedCredential(source);
  });
}

function validCalendarDate(value) {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const time = Date.parse(`${value}T00:00:00Z`);
  return Number.isFinite(time) && new Date(time).toISOString().slice(0, 10) === value;
}

export function buildConfiguredHistoryRequest({ providerId, symbol, start, end, interval = '1d' }) {
  const safeSymbol = typeof symbol === 'string' ? symbol.trim().toUpperCase() : '';
  if (!SUPPORTED_HISTORY_PROVIDERS.has(providerId)) throw new TypeError('CONFIGURED_HISTORY_PROVIDER_INVALID');
  const symbolPattern = providerId === 'IFIND' || providerId === 'HITHINK_FINANCE_API'
    ? /^\d{6}\.(SH|SZ)$/
    : /^\d{6}\.(SH|SZ|BJ)$/;
  if (!symbolPattern.test(safeSymbol)) throw new TypeError('CONFIGURED_HISTORY_SYMBOL_INVALID');
  if (providerId === 'BAOSTOCK' && safeSymbol.endsWith('.BJ')) throw new TypeError('BAOSTOCK_EXCHANGE_UNSUPPORTED');
  const daySpan = validCalendarDate(start) && validCalendarDate(end)
    ? (Date.parse(`${end}T00:00:00Z`) - Date.parse(`${start}T00:00:00Z`)) / 86_400_000
    : Number.NaN;
  if (!Number.isFinite(daySpan) || daySpan < 0 || daySpan >= 366) {
    throw new TypeError('CONFIGURED_HISTORY_DATE_RANGE_INVALID');
  }
  if (interval === '1m') {
    if (providerId !== 'IFIND') throw new TypeError('CONFIGURED_MINUTE_PROVIDER_UNSUPPORTED');
    if (start !== end) throw new TypeError('CONFIGURED_MINUTE_SAME_DAY_REQUIRED');
    return { provider_id: providerId, symbol: safeSymbol,
      start: `${start}T09:30:00+08:00`, end: `${end}T15:00:00+08:00`, adjust: 'raw', interval: '1m' };
  }
  if (interval !== '1d') throw new TypeError('CONFIGURED_HISTORY_INTERVAL_INVALID');
  return { provider_id: providerId, symbol: safeSymbol, start, end, adjust: 'raw' };
}

function validSecurityQuery(query) {
  return typeof query==='string' && query.trim().length>0 && Array.from(query).length<=30
    && !/[\p{Cc}\p{Cs}]/u.test(query) && !/(?:[a-z][a-z0-9+.-]*:\/\/|www\.)/i.test(query);
}
function minuteWindow(symbol,start,end) {
  const normalized=typeof symbol==='string'?symbol.trim().toUpperCase():'';
  if (!/^\d{6}\.(SH|SZ|BJ)$/.test(normalized) || !validCalendarDate(start) || start!==end) throw new TypeError('CONFIGURED_MINUTE_SELECTION_INVALID');
  return {provider_id:'IFIND',symbol:normalized,start:`${start}T09:30:00+08:00`,end:`${end}T15:00:00+08:00`};
}
function validObservationSecurity(observation) {
  const value=observation.security;
  if (value===undefined) return typeof observation.symbol==='string' && !observation.symbol.endsWith('.BJ');
  const validTime=time=>typeof time==='string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(time)
    && validCalendarDate(time.slice(0,10)) && Number.isFinite(Date.parse(time));
  return isRecord(value) && Object.keys(value).length===7 && validSecurityQuery(value.query)
    && typeof value.name==='string' && value.name.trim() && Array.from(value.name).length<=128
    && value.symbol===observation.symbol && value.verification==='IFIND_GET_ENTITIES_RECHECKED' && /^[a-f0-9]{64}$/.test(value.response_sha256 || '')
    && [value.acquired_at_start,value.retrieved_at].every(validTime)
    && Date.parse(value.acquired_at_start)<=Date.parse(value.retrieved_at) && Date.parse(value.retrieved_at)<=Date.parse(observation.acquired_at_start);
}

function node(tag, className = '', value = '') {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (value !== undefined && value !== null) element.textContent = String(value);
  return element;
}

function reportUrlIsDisplayable(value) {
  if (value===null) return true;
  if (typeof value!=='string' || value.length>2048 || /[\u0000-\u0020\u007f]/.test(value)) return false;
  try {const url=new URL(value);return ['https:','http:'].includes(url.protocol) && !url.username && !url.password && !url.search && !url.hash;}
  catch {return false;}
}

function buildReportQuery(symbol,start,end,type) {
  const normalized=typeof symbol==='string'?symbol.trim().toUpperCase():'';
  if (!/^\d{6}\.(SH|SZ|BJ)$/.test(normalized)) throw new TypeError('IFIND_REPORT_SYMBOL_INVALID');
  const span=validCalendarDate(start)&&validCalendarDate(end)?(Date.parse(end)-Date.parse(start))/86400000:NaN;
  if (!Number.isFinite(span) || span<0 || span>=366) throw new TypeError('IFIND_REPORT_DATE_RANGE_INVALID');
  if (type!=='' && !/^\d{1,9}$/.test(type)) throw new TypeError('IFIND_REPORT_TYPE_INVALID');
  return {provider_id:'IFIND',operation:'report_query',symbol:normalized,start,end,...(type!==''?{report_type:type}:{})};
}

function validReportQuery(response,request,binding) {
  const source=response?.source,actual=sourceRevision(source),type=request.report_type??null;
  if (!isRecord(response) || response.schema_id!=='AQN-IFIND-REPORT-QUERY/1' || response.provider_id!=='IFIND' || response.operation!=='report_query'
      || response.symbol!==request.symbol || response.requested_start!==request.start || response.requested_end!==request.end || response.report_type!==type
      || response.rights_status!=='UNKNOWN' || response.model_input_authorized!==false || response.paper_data_eligible!==false || response.execution_authority!==false
      || response.cache_status!=='NOT_STORED' || response.coverage_status!=='UNVERIFIED'
      || !['AVAILABLE','PARTIAL','EMPTY_UNVERIFIED','UNAVAILABLE'].includes(response.status)
      || !Array.isArray(response.limitations) || response.limitations.length>8 || !response.limitations.every(value=>Boolean(safeCode(value)))
      || !response.limitations.includes('IFIND_REPORT_COVERAGE_UNVERIFIED')
      || !Array.isArray(response.records) || response.records.length>200 || !Array.isArray(response.missing) || response.missing.length>1000
      || !(response.data_volume===null || typeof response.data_volume==='string' && response.data_volume.length<=128 && /^(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d{1,4})?$/.test(response.data_volume))
      || !isRecord(source) || source.provider_id!=='IFIND' || source.provider_contract_id!=='ifind_report_query'
      || source.upstream!=='THS_QUANTAPI_REPORT_QUERY' || source.endpoint!=='/report_query' || source.symbol!==request.symbol
      || source.requested_start!==request.start || source.requested_end!==request.end || source.report_type!==type || source.status!==response.status
      || typeof source.retrieved_at!=='string' || !/^\d{4}-\d{2}-\d{2}T.*(?:Z|[+-]\d{2}:\d{2})$/.test(source.retrieved_at) || !Number.isFinite(Date.parse(source.retrieved_at))
      || actual.status==='UNVERIFIED' || (binding.status==='TRACKED'?actual.status!=='TRACKED'||actual.revision!==binding.revision:binding.status!=='UNVERIFIED'&&actual.status!==binding.status)) return false;
  if (response.status==='UNAVAILABLE') return response.records.length===0 && response.missing.length===0 && Boolean(safeCode(response.error_code));
  if (response.error_code!==null || (response.status==='EMPTY_UNVERIFIED')!==(response.records.length===0)) return false;
  const limits={sec_name:128,ctime:64,report_title:1000,pdf_url:2048,seq:40};
  const fields=Object.keys(limits), nulls=new Set(),missing=new Set();
  for (const [index,record] of response.records.entries()) {
    if (!isRecord(record) || Object.keys(record).sort().join(',')!=='ctime,pdf_url,report_date,report_title,sec_name,seq,thscode'
        || record.thscode!==request.symbol || !validCalendarDate(record.report_date) || record.report_date<request.start || record.report_date>request.end
        || fields.some(field=>record[field]!==null && (typeof record[field]!=='string' || !record[field].trim() || Array.from(record[field]).length>limits[field]))
        || !reportUrlIsDisplayable(record.pdf_url) || record.seq!==null && !/^\d{1,40}$/.test(record.seq)) return false;
    for (const field of fields) if (record[field]===null) nulls.add(`${index}:${field}`);
  }
  for (const item of response.missing) {
    if (!isRecord(item) || Object.keys(item).sort().join(',')!=='code,field,row_index' || !Number.isSafeInteger(item.row_index)
        || item.row_index<0 || item.row_index>=response.records.length || !fields.includes(item.field)
        || !(item.code==='IFIND_REPORT_FIELD_MISSING' || item.field==='pdf_url' && item.code==='IFIND_REPORT_LINK_WITHHELD')) return false;
    const key=`${item.row_index}:${item.field}`;if (missing.has(key) || !nulls.has(key)) return false;missing.add(key);
  }
  return nulls.size===missing.size && (response.status!=='AVAILABLE' || missing.size===0);
}

function renderReportQuery(container,response,binding) {
  container.replaceChildren();
  container.append(node('p','field-hint',`同花顺原查询：${response.symbol} · ${response.requested_start} 至 ${response.requested_end} · 类型 ${response.report_type ?? '提供方默认'}。`));
  container.append(node('p','field-hint',`本机获取记录时间：${response.source.retrieved_at || '未提供'}；不是公告发布时间或新鲜度证明。`));
  container.append(node('p','field-hint',binding.status==='TRACKED'
    ? `本次来源修订已核对：${binding.revision}。` : '来源配置变更无法核验；仅本次明确手动查询，不代表来源配置持续一致。'));
  container.append(node('p','field-hint','本次列表未保存（NOT_STORED）；使用权 UNKNOWN。未核验保存使用权限，不供模型、成交回测或交易使用。列表没有覆盖完整性或最新性证明。'));
  for (const limitation of response.limitations) container.append(node('p','field-hint',limitation));
  if(response.error_code)container.append(node('p','field-hint',`提供方查询不可用：${response.error_code}`));
  for(const item of response.missing)container.append(node('p','field-hint',`第 ${item.row_index+1} 条 · ${item.field} · ${item.code}`));
  if (!response.records.length) {container.append(node('p','field-hint','本次没有可显示公告记录，不代表该证券没有公告或所选范围已完整覆盖。'));return;}
  const table=node('table','data-table'),head=node('thead'),header=node('tr'),body=node('tbody');
  const columns=[['report_date','原报告日期'],['thscode','原证券代码'],['sec_name','原证券名称'],['ctime','原发布时间'],['report_title','原公告标题'],['pdf_url','原PDF地址（仅文本）'],['seq','原序号']];
  for(const [,label] of columns)header.append(node('th','',label));head.append(header);
  for(const record of response.records) {const row=node('tr');for(const [field] of columns)row.append(node('td','',record[field]===null?'未提供 / 不可显示':record[field]));body.append(row);}
  table.append(head,body);const wrap=node('div','table-wrap');wrap.append(table);container.append(wrap);
}

function responseSourceTime(response) {
  const source = isRecord(response?.source) ? response.source : {};
  return text(response?.source_time)
    || text(source.source_time)
    || text(source.retrieved_at)
    || text(source.fetched_at)
    || text(source.observed_at)
    || '';
}

function returnedDateRange(rows) {
  const dates = rows.map((row) => {
    if (!isRecord(row)) return '';
    for (const key of ['trade_date', 'date', 'timestamp']) {
      const value = text(row[key], 64);
      if (value) return value.slice(0, 10);
    }
    return '';
  }).filter((value) => /^\d{4}-\d{2}-\d{2}$/.test(value)).sort();
  return dates.length ? { start: dates[0], end: dates.at(-1) } : null;
}

function missingSummary(value) {
  if (!Array.isArray(value) || !value.length) return [];
  return value.slice(0, 100).map((item) => {
    if (typeof item === 'string') return safeCode(item) || '';
    if (!isRecord(item)) return '';
    const field = text(item.field, 96);
    const code = safeCode(item.code || item.reason_code || item.status);
    const detail = field && code ? `${field} · ${code}` : field || code;
    const timestamp = typeof item.timestamp === 'string'
      && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\+08:00$/.test(item.timestamp)
      && Number.isFinite(Date.parse(item.timestamp)) ? item.timestamp : '';
    const day = typeof item.date === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(item.date)
      ? item.date : '';
    const at = timestamp || day;
    return at && detail ? `${at}：${detail}` : at || detail;
  }).filter(Boolean);
}

function numericField(value, { positive = false } = {}) {
  if (!(typeof value === 'number' || (typeof value === 'string' && value.trim()))) return false;
  const parsed = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(parsed) && (positive ? parsed > 0 : parsed >= 0);
}

function missingTradingFields(rows) {
  if (!rows.length) return [];
  const fields = [
    ['open', true], ['high', true], ['low', true], ['close', true],
    ['volume', false], ['amount', false],
  ];
  return fields.filter(([field, positive]) => rows.some((row) =>
    !isRecord(row) || !numericField(row[field], { positive }))).map(([field]) => field);
}

function validPriceObservation(value) {
  return isRecord(value) && /^mrd_[0-9a-f]{32}$/.test(value.observation_id)
    && value.dataset_id === value.observation_id && /^[0-9a-f]{64}$/.test(value.content_digest)
    && value.provider_id === 'IFIND' && value.interval === '1m' && value.adjust === 'raw'
    && /^\d{6}\.(SH|SZ)$/.test(value.symbol)
    && [value.requested_start, value.requested_end].every(time => typeof time === 'string'
      && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+08:00$/.test(time) && Number.isFinite(Date.parse(time)))
    && value.requested_start <= value.requested_end
    && value.requested_start.slice(0, 10) === value.requested_end.slice(0, 10)
    && Number.isSafeInteger(value.bar_count) && value.bar_count >= 0
    && typeof value.retrieved_at === 'string' && Number.isFinite(Date.parse(value.retrieved_at))
    && value.evidence_class === 'IFIND_MINUTE_PRICE_ONLY'
    && value.volume_unit === 'UNVERIFIED' && value.amount_unit === 'UNVERIFIED'
    && value.rights_status === 'UNKNOWN' && value.source_authenticity === 'UNVERIFIED'
    && value.model_input_authorized === false && value.paper_data_eligible === false
    && value.execution_authority === false;
}

function observationMatchesRequest(value, request) {
  return validPriceObservation(value) && value.provider_id === request.provider_id
    && value.symbol === request.symbol && value.interval === request.interval
    && value.requested_start === request.start && value.requested_end === request.end;
}

function cacheLines(response, missingFields) {
  const cache = isRecord(response.cache) ? response.cache : null;
  const written = Number.isSafeInteger(cache?.written) && cache.written >= 0 ? cache.written : null;
  const duplicates = Number.isSafeInteger(cache?.duplicates) && cache.duplicates >= 0
    ? cache.duplicates : null;
  const status = safeCode(response.cache_status);
  const reason = safeCode(response.cache_reason_code);
  const countText = written !== null && duplicates !== null
    ? `新增 ${written} 条，已存在 ${duplicates} 条` : '写入条数未提供';

  if (status === 'STORED_PRICE_ONLY') {
    return [
      '一分钟价格记录：已保存，可从下方已保存记录入口只读查看。',
      '只保存分钟价格原始记录；未写入完整成交回测缓存。量额单位、来源真实性与使用权尚未核验，不代表模型分析或撮合授权。',
    ];
  }
  if (status === 'NOT_STORED') {
    return [
      `原回测源隔离缓存：未写入（${countText}${reason ? `；原因 ${reason}` : ''}）。`,
      missingFields.length
        ? `完整成交回测字段：不完整（${missingFields.join('、')} 缺失或无效）；不可视为已可用的完整成交回测数据。`
        : '本次结果没有写入原回测缓存；原回测入口可选性未确认。',
    ];
  }
  if (status === 'STORED') {
    return [
      `原回测源隔离缓存：服务端报告已存储（${countText}）。`,
      missingFields.length
        ? `返回行仍缺少 ${missingFields.join('、')}；缓存与完整成交字段状态不一致，不能确认可用性。`
        : '原回测入口是否能选择该来源，仍以该入口实际状态为准。',
    ];
  }
  return [
    `原回测源隔离缓存：状态未知（${countText}${reason ? `；原因 ${reason}` : ''}）。`,
    missingFields.length
      ? `完整成交回测字段：不完整（${missingFields.join('、')} 缺失或无效）；原回测入口可选性未确认。`
      : '不能根据本次响应推断原回测入口已可选择。',
  ];
}

function authorizationCodes(response) {
  const source = isRecord(response.source) ? response.source : {};
  const missing = Array.isArray(response.missing) ? response.missing : [];
  const candidates = [
    response.authorization_error?.code || response.authorization_error,
    response.license_error?.code || response.license_error,
    source.status,
    ...missing.map((item) => isRecord(item) ? item.code : item),
  ];
  return [...new Set(candidates.map(safeCode).filter((code) =>
    code && /AUTH|ACCESS|PERMISSION|LICENSE|LICENCE|CREDENTIAL|PROVIDER_REJECTED/i.test(code)))];
}

export function renderResult(container, response, request) {
  container.replaceChildren();
  if (!isRecord(response) || !Array.isArray(response.rows)) {
    container.append(node('p', 'field-hint is-error', '服务端响应未包含可识别的规范历史行；结果未显示为成功。'));
    return false;
  }
  const source = isRecord(response.source) ? response.source : {};
  const responseIdentityMatches = response.provider_id === request.provider_id
    && response.symbol === request.symbol && response.adjust === 'raw'
    && source.provider_id === request.provider_id;
  const minute = request.interval === '1m';
  const rowsHaveValidIdentity = (!minute || response.interval === '1m') && response.rows.every((row) => isRecord(row)
    && row.provider_id === request.provider_id
    && (minute
      ? typeof row.timestamp === 'string'
        && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\+08:00$/.test(row.timestamp)
        && Number.isFinite(Date.parse(row.timestamp))
        && row.timestamp >= request.start && row.timestamp <= request.end
        && ['open', 'high', 'low', 'close'].every((field) => numericField(row[field], { positive: true }))
      : validCalendarDate(row.date) && row.date >= request.start && row.date <= request.end));
  if (!responseIdentityMatches || !rowsHaveValidIdentity) {
    container.append(node('p', 'field-hint is-error', '服务端响应的来源、证券、复权方式或历史行与请求不匹配；结果未显示为成功。'));
    return false;
  }
  const sourceId = safeCode(source.provider_id) || '服务端来源标识未提供';
  const manualFree = source.read_mode === 'MANUAL_FREE';
  if (manualFree && (
      source.source_available_at !== null
      || source.publication_status !== 'UNKNOWN'
      || source.coverage !== 'UNKNOWN'
      || response.model_input_authorized !== false
      || response.cache_written !== false)) {
    container.append(node('p', 'field-hint is-error', '免费日线响应的发布时间、覆盖、模型授权或缓存披露不完整；结果未显示为成功。'));
    return false;
  }
  const returnedRange = returnedDateRange(response.rows);
  const missingFields = missingTradingFields(response.rows);
  const cacheStatus = safeCode(response.cache_status);
  if (cacheStatus === 'STORED_PRICE_ONLY' && (!minute
      || !observationMatchesRequest(response.price_observation, request)
      || response.price_observation.bar_count !== response.rows.length)) {
    container.append(node('p', 'field-hint is-error', '已保存分钟记录的身份或请求区间不匹配；未显示为保存成功。'));
    return false;
  }
  const rows = [
    `${minute ? '一分钟行情' : '规范日线'}条数：${response.rows.length}`,
    `请求区间：${request.start} 至 ${request.end}`,
    `${minute ? '返回数据区间' : '实际数据日期范围'}：${returnedRange ? `${returnedRange.start} 至 ${returnedRange.end}` : '未返回可识别的日期字段'}`,
    `服务端来源：${sourceId}`,
    `提供方响应状态：${safeCode(source.status) || '未提供'}`,
    manualFree
      ? `实际获取时间：${responseSourceTime(response) || '未提供'}`
      : `来源时间：${responseSourceTime(response) || '未提供'}`,
    `Paper 数据资格：${response.paper_data_eligible === false ? '未获资格（服务端返回 false）' : '未确认；不作资格推断'}。`,
    `执行授权：${response.execution_authority === false ? '未授予（服务端返回 false）' : '未确认；不作授权推断'}。`,
  ];
  if (response.model_input_authorized === false) {
    rows.push('模型输入授权：未授予（本次仅展示，不自动送入研究模型）。');
  }
  if (!minute) rows.push('本次查询返回所选来源的日线数据，不代表实时行情；实际数据日期按返回行的交易日范围确定。');
  // Unit and coverage claims are shown only when the server source states
  // them; existing TuShare/iFinD sources carry no such fields and render
  // exactly as before.
  const volumeUnit = text(source.volume_unit, 32);
  const amountUnit = text(source.amount_unit, 32);
  if (volumeUnit || amountUnit) {
    rows.push(`单位：成交量 ${volumeUnit || '未提供'}、成交额 ${amountUnit || '未提供'}`
      + `${text(source.currency, 16) ? `（${text(source.currency, 16)} 计价）` : ''}`
      + (manualFree
        ? '；每行日期为交易日数据时间，上方为本机实际获取时间。'
        : '；每行日期为交易日数据时间，上方来源时间为本机实际获取时间。'));
  }
  if (manualFree) {
    rows.push(`适配器契约：${safeIdentity(source.provider_contract_id) || '未提供'}`);
    rows.push(`上游：${safeCode(source.upstream) || '未提供'}`);
    rows.push('来源发布时间：未知（提供方未提供可用发布时间；不能把获取时间当发布时间）。');
    const configuredTimeout = source.configured_timeout_seconds;
    const effectiveTimeout = source.effective_timeout_seconds;
    if (typeof configuredTimeout === 'number' && Number.isFinite(configuredTimeout)
        && configuredTimeout >= 1 && configuredTimeout <= 60) {
      const knownEffective = typeof effectiveTimeout === 'number'
        && Number.isFinite(effectiveTimeout) && effectiveTimeout > 0
        && effectiveTimeout <= configuredTimeout;
      rows.push(`单次请求超时：设置 ${configuredTimeout} 秒；当前来源实际参数 ${knownEffective ? `${effectiveTimeout} 秒` : '未知'}`
        + `${knownEffective && effectiveTimeout < configuredTimeout ? '（受安全上限限制）' : ''}。整个批次耗时不由此值保证。`);
    }
  }
  if (safeCode(source.coverage)) {
    rows.push(`覆盖状态：${source.coverage === 'UNKNOWN'
      ? '未知（本次未与交易日历交叉核对）' : safeCode(source.coverage)}。`);
  }
  if (minute && source.price_completeness === 'PARTIAL'
      && Number.isSafeInteger(source.price_gap_count) && source.price_gap_count >= 0) {
    rows.push(`本次响应有 ${source.price_gap_count} 个时间点缺少价格；列表省略不完整的价格行，不代表当时没有交易。`);
  } else if (minute && source.price_completeness === 'UNATTESTED') {
    rows.push('提供方未返回明确的价格空值；数据时间覆盖仍未核验。');
  }
  const summary = node('ul', 'field-hint configured-history-summary');
  for (const item of rows) summary.append(node('li', '', item));
  container.append(summary);

  if (minute) {
    if (cacheStatus === 'NOT_STORED') {
      const reason = safeCode(response.cache_reason_code);
      container.append(node('p', 'field-hint is-warning', `本次一分钟价格记录未保存${reason ? `：${reason}` : '，服务端未提供保存原因'}；不能从已保存记录入口假定可以找回。`));
    }
    container.append(node('p', 'field-hint', '时间为北京时间。下列为 iFinD 分钟响应中的价格记录，来源真实性尚未独立核验；成交量、成交额单位尚未确认，不据此撮合。'));
    const table = node('table', 'data-table');
    const head = node('tr');
    for (const label of ['北京时间', '开盘', '最高', '最低', '收盘']) head.append(node('th', '', label));
    const thead = node('thead'); thead.append(head); table.append(thead);
    const body = node('tbody');
    for (const row of response.rows.slice(-30)) {
      const tr = node('tr');
      for (const value of [row.timestamp, row.open, row.high, row.low, row.close]) tr.append(node('td', '', value));
      body.append(tr);
    }
    table.append(body);
    const wrapper = node('div', 'table-wrap'); wrapper.append(table); container.append(wrapper);
    if (response.rows.length > 30) container.append(node('p', 'field-hint', `仅展示最后 30 条，共 ${response.rows.length} 条。`));
  }
  const cache = cacheLines(response, missingFields);
  for (const item of cache) {
    container.append(node('p', missingFields.length || cacheStatus === 'NOT_STORED'
      ? 'field-hint is-warning' : 'field-hint', item));
  }

  const missingCount = Array.isArray(response.missing) ? response.missing.length : null;
  const missing = missingSummary(response.missing);
  if (missingCount > 0) {
    const list = node('ul', 'field-hint configured-history-missing');
    for (const item of missing) list.append(node('li', '', item));
    const shownCount = Math.min(missing.length, 100);
    const suffix = missingCount > shownCount ? `（仅显示前 ${shownCount} 项）` : '';
    container.append(node('p', 'field-hint', `服务端报告 ${missingCount} 项缺失或异常字段${suffix}：`), list);
    if (!missing.length) container.append(node('p', 'field-hint', '缺失详情未通过安全字段校验，未显示原始值。'));
  } else if (Array.isArray(response.missing)) {
    container.append(node('p', 'field-hint', response.missing.length
      ? `服务端报告 ${response.missing.length} 项缺失或异常信息，详情字段未提供。`
      : '服务端未报告缺失或异常字段。'));
  } else {
    container.append(node('p', 'field-hint', '缺失字段状态：服务端未提供。'));
  }

  for (const code of authorizationCodes(response)) {
    container.append(node('p', 'field-hint is-error', `服务端授权/许可状态：${code}`));
  }
  if (!minute) {
    container.append(node('p', 'field-hint', '本操作独立查询并展示所选来源的日线数据，不会自动启动回测或送入模型。缓存、模型输入、Paper 与执行状态仍按回执分别显示。'));




  }
  const hasCacheDto = isRecord(response.cache)
    && Number.isSafeInteger(response.cache.written) && response.cache.written >= 0
    && Number.isSafeInteger(response.cache.duplicates) && response.cache.duplicates >= 0
    && (minute ? ['STORED_PRICE_ONLY', 'NOT_STORED'] : ['STORED', 'NOT_STORED']).includes(cacheStatus);
  return responseIdentityMatches && rowsHaveValidIdentity
    && Array.isArray(response.missing) && hasCacheDto
    && response.paper_data_eligible === false && response.execution_authority === false;
}

function requestErrorCode(error) {
  return safeCode(error?.body?.error_code || error?.body?.error || error?.body?.code || error?.code)
    || (Number.isSafeInteger(error?.status) ? `HTTP_${error.status}` : 'CONFIGURED_HISTORY_FETCH_FAILED');
}

function validRawLiquidity(response, request, binding) {
  if (!isRecord(response) || response.provider_id !== 'IFIND' || response.operation !== 'minute_raw_liquidity'
      || response.symbol !== request.symbol || response.interval !== '1m' || response.cache_status !== 'NOT_STORED'
      || response.paper_data_eligible !== false || response.model_input_authorized !== false || response.execution_authority !== false
      || !Array.isArray(response.rows) || response.rows.length > 1440 || !Array.isArray(response.missing) || response.missing.length > 2880) return false;
  const source = response.source;
  if (!isRecord(source) || source.provider_id !== 'IFIND' || source.provider_contract_id !== 'ifind_minute_raw_liquidity'
      || source.upstream !== 'THS_QUANTAPI_HIGH_FREQUENCY' || source.endpoint !== '/high_frequency'
      || source.symbol !== request.symbol || source.requested_start !== request.start || source.requested_end !== request.end
      || source.volume_unit !== 'UNVERIFIED' || source.amount_unit !== 'UNVERIFIED' || source.rights_status !== 'UNKNOWN'
      || typeof source.retrieved_at !== 'string' || !Number.isFinite(Date.parse(source.retrieved_at))
      || !['OK', 'PARTIAL', 'NO_DATA', 'UNAVAILABLE'].includes(source.status)) return false;
  const actual = sourceRevision(source);
  if (actual.status === 'UNVERIFIED'
      || (binding.status === 'TRACKED' && (actual.status !== 'TRACKED' || actual.revision !== binding.revision))
      || (binding.status !== 'TRACKED' && binding.status !== 'UNVERIFIED' && actual.status !== binding.status)) return false;
  const missing = new Set();
  let previous = '';
  for (const row of response.rows) {
    if (!isRecord(row) || Object.keys(row).length !== 3 || typeof row.time !== 'string'
        || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\+08:00$/.test(row.time)
        || !validCalendarDate(row.time.slice(0, 10)) || !Number.isFinite(Date.parse(row.time))
        || row.time < request.start || row.time > request.end || row.time <= previous) return false;
    previous = row.time;
    for (const field of ['volume_raw', 'amount_raw']) {
      const value = row[field];
      if (value === null) missing.add(`${row.time}|${field}`);
      else if (typeof value !== 'string' || value.length > 128
          || !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,4})?$/.test(value)) return false;
    }
  }
  if (response.missing.length !== missing.size) return false;
  for (const item of response.missing) {
    if (!isRecord(item) || Object.keys(item).length !== 3 || item.code !== 'IFIND_MINUTE_RAW_LIQUIDITY_MISSING'
        || !missing.delete(`${item.time}|${item.field}`)) return false;
  }
  const hasNull = response.missing.length > 0;
  if (source.status === 'UNAVAILABLE') return !response.rows.length && !hasNull && Boolean(safeCode(response.error_code));
  if (response.error_code !== null) return false;
  return source.status === 'NO_DATA' ? !response.rows.length && !hasNull
    : response.rows.length > 0 && (source.status === 'PARTIAL' ? hasNull : !hasNull);
}

function renderRawLiquidity(container, response, binding) {
  container.replaceChildren();
  const source = response.source;
  container.append(node('p', 'field-hint', `${response.symbol} · ${source.requested_start} 至 ${source.requested_end} · ${source.status}`),
    node('p', 'field-hint', `本机获取记录时间：${source.retrieved_at}。逐行时间为提供方分钟时间；未据此判定实时或新鲜。`),
    node('p', 'field-hint is-warning', '原始成交量、成交额的单位均未知（UNVERIFIED）；不换算、不补零、不保存。不能用于成交回测、撮合、模型输入或交易执行。'));
  if (binding.status !== 'TRACKED') container.append(node('p', 'field-hint is-warning', '来源配置变更无法核验；仅为本次明确手动读取的结果。'));
  if (!response.rows.length) {
    container.append(node('p', 'field-hint', source.status === 'UNAVAILABLE'
      ? `提供方原始量额不可用：${response.error_code}。未返回数据，不会自动重试。`
      : '本次未返回原始分钟量额；没有用零或其他数据替代。'));
    return;
  }
  container.append(node('p', 'field-hint', `原始分钟记录 ${response.rows.length} 条；缺失字段 ${response.missing.length} 项。`));
  const table = node('table', 'data-table'), head = node('thead'), header = node('tr'), body = node('tbody');
  for (const label of ['提供方分钟时间', '原始成交量（单位未知）', '原始成交额（单位未知）']) header.append(node('th', '', label));
  head.append(header);
  for (const row of response.rows) {
    const line = node('tr');
    line.append(node('td', '', row.time));
    for (const field of ['volume_raw', 'amount_raw']) line.append(node('td', '', row[field] === null
      ? '缺失 · IFIND_MINUTE_RAW_LIQUIDITY_MISSING' : row[field]));
    body.append(line);
  }
  table.append(head, body);
  const wrap = node('div', 'table-wrap'); wrap.append(table); container.append(wrap);
}

function validStoredObservationSummary(value) {
  if (!isRecord(value) || !/^mrd_[a-f0-9]{32}$/.test(value.observation_id) || value.dataset_id !== value.observation_id
      || !/^[a-f0-9]{64}$/.test(value.content_digest) || !/^[a-f0-9]{64}$/.test(value.response_sha256)
      || value.provider_id !== 'IFIND' || !/^\d{6}\.(SH|SZ|BJ)$/.test(value.symbol) || value.interval !== '1m'
      || value.evidence_class !== 'IFIND_MINUTE_RAW_OBSERVATION' || value.volume_unit !== 'UNVERIFIED' || value.amount_unit !== 'UNVERIFIED'
      || value.timestamp_basis !== 'UNVERIFIED' || value.rights_status !== 'UNKNOWN' || value.source_authenticity !== 'UNVERIFIED'
      || value.model_input_authorized !== false || value.paper_data_eligible !== false || value.execution_authority !== false
      || !Number.isSafeInteger(value.bar_count) || value.bar_count < 0 || value.bar_count > 1440 || sourceRevision(value).status === 'UNVERIFIED') return false;
  const validTime = time => typeof time === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(time)
    && validCalendarDate(time.slice(0,10)) && Number.isFinite(Date.parse(time));
  return [value.requested_start,value.requested_end].every(time=>validTime(time) && time.endsWith('+08:00'))
    && value.requested_start <= value.requested_end && value.requested_start.slice(0,10) === value.requested_end.slice(0,10)
    && validTime(value.acquired_at_start) && validTime(value.retrieved_at)
    && Date.parse(value.acquired_at_start) <= Date.parse(value.retrieved_at) && validObservationSecurity(value);
}

function validStoredObservationDirectory(response, filter, account, previous) {
  if (!isRecord(response) || response.provider_id !== 'IFIND' || response.account_id !== account
      || response.schema_id !== 'AQN-IFIND-MINUTE-DISCOVERY-PAGE/1' || response.symbol !== filter.symbol
      || response.requested_start !== filter.start || response.requested_end !== filter.end
      || response.scope !== 'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY' || response.read_only !== true
      || response.model_input_authorized !== false || response.paper_data_eligible !== false || response.execution_authority !== false
      || response.scan_limit !== 256 || !Number.isSafeInteger(response.scanned_count) || response.scanned_count < 0 || response.scanned_count > 256
      || !(response.next_cursor === null || typeof response.next_cursor === 'string' && response.next_cursor.length>0 && response.next_cursor.length<=16384)
      || response.truncated !== (response.next_cursor !== null)
      || typeof response.discovery_id !== 'string' || !/^isd_[a-f0-9]{32}$/.test(response.discovery_id)
      || response.directory_consistency !== 'METADATA_CHECKED_NOT_SNAPSHOT' || response.cursor_idle_timeout_seconds !== 600
      || !Number.isSafeInteger(response.page_number) || response.page_number !== (previous ? previous.page_number+1 : 1)
      || !Number.isSafeInteger(response.scanned_total) || response.scanned_total !== (previous?.scanned_total || 0)+response.scanned_count
      || previous && (response.discovery_id!==previous.discovery_id || response.next_cursor===previous.next_cursor)
      || !Array.isArray(response.observations) || response.observations.length > 20 || !Array.isArray(response.unavailable)
      || response.unavailable.length + response.observations.length > response.scanned_count) return false;
  const ids = new Set();
  for (const item of response.observations) {
    if (!validStoredObservationSummary(item) || item.symbol !== filter.symbol
        || item.requested_end < filter.start || item.requested_start > filter.end || ids.has(item.observation_id)) return false;
    ids.add(item.observation_id);
  }
  for (const item of response.unavailable) {
    if (!isRecord(item) || !/^mrd_[a-f0-9]{32}$/.test(item.observation_id) || !safeCode(item.code) || ids.has(item.observation_id)) return false;
    ids.add(item.observation_id);
  }
  return true;
}

function validMinuteObservation(response, request, binding) {
  if (!isRecord(response) || response.provider_id !== 'IFIND' || response.symbol !== request.symbol || response.interval !== '1m'
      || response.cache_status !== 'STORED_RAW_OBSERVATION' || response.paper_data_eligible !== false
      || response.model_input_authorized !== false || response.execution_authority !== false
      || !Array.isArray(response.rows) || response.rows.length > 1440 || !Array.isArray(response.missing) || response.missing.length > 8640) return false;
  const observation = response.observation, source = response.source;
  if (!isRecord(observation) || !isRecord(source) || !/^mrd_[a-f0-9]{32}$/.test(observation.observation_id)
      || observation.dataset_id !== observation.observation_id || !/^[a-f0-9]{64}$/.test(observation.content_digest)
      || !/^[a-f0-9]{64}$/.test(observation.response_sha256)
      || observation.bar_count !== response.rows.length || !Number.isSafeInteger(observation.bar_count)
      || source.provider_contract_id !== 'ifind_minute_observation' || source.adapter_version !== 'AQN-IFIND-MINUTE-OBSERVATION/2'
      || source.upstream !== 'THS_QUANTAPI_HIGH_FREQUENCY' || source.endpoint !== '/high_frequency'
      || source.adjust !== 'raw' || source.timezone !== 'Asia/Shanghai' || source.status !== 'AVAILABLE') return false;
  if (!validObservationSecurity(observation) || (observation.security === undefined) !== (source.security === undefined)
      || (observation.security && (!isRecord(source.security) || Object.keys(source.security).length!==7
        || Object.keys(observation.security).some(key=>observation.security[key]!==source.security[key])))) return false;
  if (request.security_query !== undefined && (observation.security?.query !== request.security_query || observation.security?.symbol !== request.symbol)) return false;
  const fixed = {provider_id:'IFIND',symbol:request.symbol,interval:'1m',requested_start:request.start,requested_end:request.end,
    evidence_class:'IFIND_MINUTE_RAW_OBSERVATION',volume_unit:'UNVERIFIED',amount_unit:'UNVERIFIED',timestamp_basis:'UNVERIFIED',
    rights_status:'UNKNOWN',source_authenticity:'UNVERIFIED',model_input_authorized:false,paper_data_eligible:false,execution_authority:false};
  if (Object.entries(fixed).some(([field,value])=>observation[field]!==value || source[field]!==value)) return false;
  for (const field of ['observation_id','dataset_id','content_digest','response_sha256','bar_count','source_revision','source_revision_status','retrieved_at','acquired_at_start']) {
    if (source[field] !== observation[field]) return false;
  }
  const validTime = value => typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(value)
    && validCalendarDate(value.slice(0,10)) && Number.isFinite(Date.parse(value));
  if (!validTime(observation.acquired_at_start) || !validTime(observation.retrieved_at)
      || Date.parse(observation.acquired_at_start) > Date.parse(observation.retrieved_at)) return false;
  const actual = sourceRevision(observation);
  if (actual.status === 'UNVERIFIED'
      || (binding.status === 'TRACKED' && (actual.status !== 'TRACKED' || actual.revision !== binding.revision))
      || (binding.status !== 'TRACKED' && binding.status !== 'UNVERIFIED' && actual.status !== binding.status)) return false;
  const missing = new Set();
  let previous = '';
  for (const row of response.rows) {
    if (!isRecord(row) || Object.keys(row).length !== 7 || typeof row.timestamp !== 'string'
        || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:00\+08:00$/.test(row.timestamp)
        || !validCalendarDate(row.timestamp.slice(0,10)) || !Number.isFinite(Date.parse(row.timestamp))
        || row.timestamp < request.start || row.timestamp > request.end || row.timestamp <= previous) return false;
    previous = row.timestamp;
    for (const field of ['open','high','low','close','volume_raw','amount_raw']) {
      const value = row[field];
      if (value === null) missing.add(`${row.timestamp}|${field}`);
      else if (typeof value !== 'string' || value.length > 128
          || !/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,4})?$/.test(value)
          || (!field.endsWith('_raw') && !/[1-9]/.test(value.split(/[eE]/)[0]))) return false;
    }
  }
  if (response.missing.length !== missing.size) return false;
  for (const item of response.missing) {
    if (!isRecord(item) || Object.keys(item).length !== 3 || item.code !== 'IFIND_MINUTE_OBSERVATION_FIELD_MISSING'
        || !missing.delete(`${item.timestamp}|${item.field}`)) return false;
  }
  return true;
}

function renderMinuteObservation(container, response, binding) {
  container.replaceChildren();
  const observation = response.observation;
  container.append(node('p', 'field-hint', `同次六字段原始观察已保存：${observation.observation_id} · ${response.symbol} · ${observation.bar_count} 条。`),
    node('p', 'field-hint', `同次响应摘要：${observation.response_sha256}；记录摘要：${observation.content_digest}。`),
    node('p', 'field-hint', `请求窗口：${observation.requested_start} 至 ${observation.requested_end}。本机获取开始：${observation.acquired_at_start}；本机取得：${observation.retrieved_at}。`),
    node('p', 'field-hint is-warning', '六字段来自同一次响应，未与其他次价格或量额拼接。保存不等于可用：量额单位、分钟时间含义与来源真实性均未核验，使用权 UNKNOWN；模型输入、成交回测及交易执行均未获授权。'),
    node('p', 'field-hint', `缺失字段 ${response.missing.length} 项；保留原数值字符串，不换算、不补零。记录只保存到原分钟存储，未写入完整成交回测缓存。`));
  if (observation.security) container.append(node('p','field-hint',`原证券检索：${observation.security.query} → ${observation.security.name} · ${observation.security.symbol}；检索响应摘要 ${observation.security.response_sha256}，本机取得 ${observation.security.retrieved_at}。这是原检索绑定，不是模型或交易授权。`));
  if (binding.status !== 'TRACKED') container.append(node('p', 'field-hint is-warning', '来源配置变更无法核验；记录保存时的来源修订未被证明可追踪，不能据此确认读取期间配置未变化。'));
  if (!response.rows.length) { container.append(node('p', 'field-hint', '同次响应未提供分钟行，不能据保存回执推断已取得行情。')); return; }
  const table=node('table','data-table'),head=node('thead'),header=node('tr'),body=node('tbody');
  for (const title of ['原分钟时间（含义未核验）','开盘','最高','最低','收盘','原始量（单位未知）','原始额（单位未知）']) header.append(node('th','',title));
  head.append(header);
  for (const row of response.rows) {
    const line=node('tr');line.append(node('td','',row.timestamp));
    for (const field of ['open','high','low','close','volume_raw','amount_raw']) line.append(node('td','',row[field] === null ? '缺失 · IFIND_MINUTE_OBSERVATION_FIELD_MISSING' : row[field]));
    body.append(line);
  }
  table.append(head,body);const wrap=node('div','table-wrap');wrap.append(table);container.append(wrap);
}

// Fragment references are untrusted local navigation hints, never authorization.
function observationFragment(value) {
  if (typeof value!=='string' || !value.startsWith('#ifind-observation=') || value.length>1024) return null;
  try {
    const ref=JSON.parse(decodeURIComponent(value.slice('#ifind-observation='.length)));
    if (!isRecord(ref) || Object.keys(ref).sort().join(',')!=='account_id,content_digest,observation_id,symbol,version'
        || ref.version!==1 || typeof ref.account_id!=='string' || !/^paper-account-[a-f0-9]{32}$/.test(ref.account_id)
        || typeof ref.symbol!=='string' || !/^\d{6}\.(SH|SZ|BJ)$/.test(ref.symbol)
        || typeof ref.observation_id!=='string' || !/^mrd_[a-f0-9]{32}$/.test(ref.observation_id)
        || typeof ref.content_digest!=='string' || !/^[a-f0-9]{64}$/.test(ref.content_digest)) return null;
    return Object.freeze(ref);
  } catch { return null; }
}

export function bindConfiguredHistory({ postRequest = apiPost } = {}) {
  const form = document.getElementById('configured-history-form');
  const providerSelect = document.getElementById('configured-history-provider');
  const intervalSelect = document.getElementById('configured-history-interval');
  const symbolInput = document.getElementById('configured-history-symbol');
  const startInput = document.getElementById('configured-history-start');
  const endInput = document.getElementById('configured-history-end');
  const submitButton = document.getElementById('configured-history-fetch');
  const status = document.getElementById('configured-history-status');
  const result = document.getElementById('configured-history-result');
  if (!form || !providerSelect || !symbolInput || !startInput || !endInput || !submitButton || !status || !result) {
    return null;
  }

  let records = [];
  let historyConfigUnreadable = false;
  let catalogReady = false;
  let selectedProvider = '';
  let selectedSourceSignature = '';
  let busy = false;
  let requestSequence = 0;
  let controller = null;
  let accountId = null;
  let accountGeneration = null;
  let linkedObservation=observationFragment(globalThis.location?.hash);
  let linkedAccountGeneration=null;
  let validationMessage = '';
  let observations = [];
  let discoveryPage=null, discoveryActive=true;
  let rawBusy = false, rawSequence = 0, rawController = null;
  let reportBusy=false, reportSequence=0, reportController=null;
  let securityBusy=false, securitySequence=0, securityController=null, securityCandidates=[], securitySelection=null, securityQuery='';
  const savedControls = node('section', 'stack-2 configured-minute-records');
  const savedTitle = node('h4', 'card-title', '已保存的一分钟原始记录');
  const kindLabel = node('label', '', '记录类型（分别读取，不互相拼接）');kindLabel.htmlFor='configured-minute-record-kind';
  const recordKind = node('select','select');recordKind.id='configured-minute-record-kind';
  for (const [value,label] of [['PRICE_ONLY','价格记录（OHLC）'],['RAW_OBSERVATION','同次六字段原始观察']]) {
    const option=node('option','',label);option.value=value;recordKind.append(option);
  }
  recordKind.value='PRICE_ONLY';
  const savedHint = node('p', 'field-hint', '只读取当前账户已保存记录，不连接提供方。保存不代表模型分析、成交回测或交易授权。');
  const listButton = node('button', 'btn', '查看已保存记录');
  listButton.id = 'configured-minute-list'; listButton.type = 'button';
  const nextPageButton=node('button','btn','下一页（本地只读）');
  nextPageButton.id='configured-minute-next';nextPageButton.type='button';nextPageButton.hidden=true;nextPageButton.disabled=true;
  const observationLabel = node('label', '', '选择已保存记录');
  observationLabel.htmlFor = 'configured-minute-observation';
  const observationSelect = node('select', 'select');
  observationSelect.id = 'configured-minute-observation';
  const readButton = node('button', 'btn', '读取所选记录');
  readButton.id = 'configured-minute-read'; readButton.type = 'button';
  const savedStatus = node('p', 'field-hint', '点击查看后才读取本地记录。');
  savedStatus.id = 'configured-minute-status';
  savedStatus.setAttribute?.('role', 'status'); savedStatus.setAttribute?.('aria-live', 'polite');
  const unavailableList = node('ul', 'field-hint configured-minute-unavailable');
  unavailableList.id = 'configured-minute-unavailable';
  const linkedStatus=node('p','field-hint');linkedStatus.id='configured-minute-linked-status';
  if (globalThis.location?.hash?.startsWith('#ifind-observation=') && !linkedObservation) linkedStatus.textContent='研究引用格式无法核对，已拒绝定位。';
  const linkedRead=node('button','btn','核对并读取研究引用');linkedRead.type='button';linkedRead.id='configured-minute-linked-read';
  savedControls.append(linkedStatus,linkedRead);
  savedControls.append(savedTitle, savedHint, kindLabel, recordKind, listButton, nextPageButton, observationLabel, observationSelect, readButton, savedStatus, unavailableList);
  document.getElementById('configured-history-panel')?.append(savedControls);
  const rawControls = node('section', 'stack-2 configured-minute-raw-liquidity');
  const rawButton = node('button', 'btn', '读取原始分钟量额');
  rawButton.id = 'configured-minute-raw-fetch'; rawButton.type = 'button';
  const observationButton = node('button', 'btn', '获取并保存同次六字段');
  observationButton.id = 'configured-minute-observation-fetch'; observationButton.type = 'button';
  const rawStatus = node('p', 'field-hint', '选择已配置 iFinD、一分钟频率及同一天后，点击才会连接提供方。');
  rawStatus.id = 'configured-minute-raw-status';
  rawStatus.setAttribute?.('role', 'status'); rawStatus.setAttribute?.('aria-live', 'polite');
  const rawResult = node('div', 'stack-2'); rawResult.id = 'configured-minute-raw-result';
  const securityLabel=node('label','','按证券名称检索（仅明确选中后允许北交所观察）');securityLabel.htmlFor='configured-minute-security-query';
  const securityInput=node('input','input');securityInput.id='configured-minute-security-query';securityInput.type='text';securityInput.autocomplete='off';
  const securitySearch=node('button','btn','检索证券');securitySearch.id='configured-minute-security-search';securitySearch.type='button';
  const securitySelect=node('select','select');securitySelect.id='configured-minute-security-select';securitySelect.setAttribute?.('aria-label','明确选择检索候选证券');
  const securityStatus=node('p','field-hint','可保留原手填沪深代码，或明确检索并选中证券；不会自动联网。');securityStatus.id='configured-minute-security-status';
  function invalidateSecurity(message='检索选择已失效，请重新检索并明确选择；手填入口仍仅支持沪深代码。') {
    securitySequence+=1;securityController?.abort();securityController=null;securityBusy=false;securityCandidates=[];securitySelection=null;securityQuery='';
    securitySelect.replaceChildren();securitySelect.value='';securityStatus.textContent=message;
  }
  function activeSecurity() {
    const selected=securitySelection;
    return selected && selected.accountId===accountId && selected.accountGeneration===accountGeneration && selected.signature===selectedSourceSignature
      && selected.generation===securitySequence && selected.query===securityInput.value && selected.symbol===symbolInput.value.trim().toUpperCase()
      && catalogReady && selectedProvider==='IFIND' && securityCandidates.some(item=>item.symbol===selected.symbol && item.name===selected.name) ? selected : null;
  }
  rawControls.append(node('h4', 'card-title', '一分钟原始观察'),
    node('p', 'field-hint', '可单独读取原始量额，或明确获取并保存同次六字段；两种操作不拼接。量额单位未知，不写入完整回测缓存，不授予模型和交易资格。'), securityLabel, securityInput, securitySearch, securitySelect, securityStatus, rawButton, observationButton, rawStatus, rawResult);
  document.getElementById('configured-history-panel')?.append(rawControls);

  const reportControls=node('section','stack-2 configured-reports');
  const reportTypeLabel=node('label','','公告类型（可选，按提供方类型编号）');reportTypeLabel.htmlFor='configured-report-type';
  const reportType=node('input','input');reportType.id='configured-report-type';reportType.type='text';reportType.autocomplete='off';reportType.inputMode='numeric';reportType.placeholder='留空不限定，或输入 1–9 位类型编号';
  const reportButton=node('button','btn','查询同花顺公告列表');reportButton.id='configured-report-fetch';reportButton.type='button';
  const reportStatus=node('p','field-hint','使用上方单一证券与开始、结束日期；明确点击才请求提供方，不自动轮询。');reportStatus.id='configured-report-status';
  reportStatus.setAttribute?.('role','status');reportStatus.setAttribute?.('aria-live','polite');
  const reportResult=node('div','stack-2');reportResult.id='configured-report-result';
  reportControls.append(node('h4','card-title','同花顺公告查询'),
    node('p','field-hint','本次仅查看提供方返回的公告列表。标题和链接按文字呈现，不自动打开、下载或送入模型；没有查询结果不代表没有公告或范围完整。'),
    reportTypeLabel,reportType,reportButton,reportStatus,reportResult);
  document.getElementById('configured-history-panel')?.append(reportControls);
  function clearReports(message='账户、来源或查询条件已变化，旧公告结果已清除；需明确点击重新查询。') {
    reportSequence+=1;reportController?.abort();reportController=null;reportBusy=false;
    reportResult.replaceChildren();reportStatus.textContent=message;
  }
  reportType.addEventListener('input',()=>{clearReports();updateButton();});
  reportType.addEventListener('change',()=>{clearReports();updateButton();});
  reportButton.addEventListener('click',async()=>{
    if (reportBusy || !discoveryActive || !accountId || !catalogReady || selectedProvider!=='IFIND' || !configuredSelection()) return;
    let request;
    try {request=buildReportQuery(symbolInput.value,startInput.value,endInput.value,reportType.value);}
    catch {reportStatus.textContent='请填写单一沪深或北交所证券、有效起止日期（含端点最多 366 天），类型留空或填 1–9 位数字。';return;}
    const binding=sourceRevision(configuredSelection());
    if(binding.status==='TRACKED')request.expected_source_revision=binding.revision;
    const sequence=++reportSequence,owner=accountId,generation=accountGeneration,signature=selectedSourceSignature;
    const parameters=()=>JSON.stringify([symbolInput.value,startInput.value,endInput.value,reportType.value,intervalSelect?.value]);
    const originalParameters=parameters(),abort=new AbortController();reportController=abort;reportBusy=true;
    const current=()=>sequence===reportSequence && reportController===abort && discoveryActive && accountId===owner && accountGeneration===generation
      && Boolean(owner) && catalogReady && selectedProvider==='IFIND' && selectedSourceSignature===signature && parameters()===originalParameters;
    reportResult.replaceChildren();reportStatus.textContent='正在手动查询同花顺公告列表；供应商或套餐是否支持该证券以实际返回为准，不自动重试。';updateButton();
    try {
      const response=await postRequest('/api/workbench/configured_history_fetch',request,{signal:abort.signal,timeoutMs:CONFIGURED_HISTORY_TIMEOUT_MS});
      if(!current())return;
      if(!validReportQuery(response,request,binding)) {reportStatus.textContent='公告响应的证券、日期、来源修订、字段或使用边界无法核验；未显示数据，不把未知返回视为空公告。';return;}
      renderReportQuery(reportResult,response,binding);
      reportStatus.textContent=response.status==='UNAVAILABLE' ? `公告查询不可用：${response.error_code}。未确认任何覆盖，不会自动重试。`
        : response.status==='EMPTY_UNVERIFIED' ? '本次未返回公告，覆盖范围未知；不能认定没有公告。'
        : `已显示本次原公告列表 ${response.records.length} 条${response.status==='PARTIAL'?'，部分字段缺失或链接不可显示':''}；未保存，覆盖与使用资格仍未核验。`;
    } catch(error) {
      if(current())reportStatus.textContent=`公告查询未完成：${requestErrorCode(error)}。接口权限或返回状态请按原原因核对；不会自动重试、下载或调用模型。`;
    } finally {if(current()){reportController=null;reportBusy=false;updateButton();}}
  });

  function clearRawLiquidity(message = '参数或来源已变化，旧原始观察结果已清除；需明确点击重新读取。') {
    rawSequence += 1; rawController?.abort(); rawController = null; rawBusy = false;
    rawResult.replaceChildren(); rawStatus.textContent = message;
  }


  function setAccountContext(context) {
    const nextAccount = typeof context?.accountId === 'string' && context.accountId.trim()
      ? context.accountId : null;
    const nextGeneration = Number.isSafeInteger(context?.generation) && context.generation >= 0
      ? context.generation : null;
    const knownAccount = nextGeneration === null ? null : nextAccount;
    if (accountId === knownAccount && accountGeneration === nextGeneration) return;
    clearReports(knownAccount?'账户已变化，旧公告结果已清除；需手动查询当前账户。':'账户身份未知，不能查询或显示前一账户公告。');
    invalidateSecurity('账户已变化，原证券检索和选择已清除。');
    clearRawLiquidity(knownAccount ? '账户已变化，旧原始观察结果已清除；需手动读取当前账户。' : '当前账户身份未确认，不能读取原始分钟观察。');
    if (linkedAccountGeneration!==null) {
      linkedObservation=null;linkedAccountGeneration=null;
      linkedStatus.textContent='账户代次已变化，原研究引用已失效；请从当前账户研究记录重新定位。';
    } else if (linkedObservation && knownAccount) {
      if (linkedObservation.account_id===knownAccount) linkedAccountGeneration=nextGeneration;
      else { linkedObservation=null;linkedStatus.textContent='研究引用不属于当前账户，已拒绝定位。'; }
    }
    accountId = knownAccount;
    accountGeneration = nextGeneration;
    // An identical provider configuration can belong to different accounts.
    // Invalidate the request even if A -> B -> A returns the same metadata.
    requestSequence += 1;
    controller?.abort();
    controller = null;
    busy = false;
    catalogReady = false;
    records = [];
    selectedProvider = '';
    selectedSourceSignature = '';
    providerSelect.replaceChildren();
    providerSelect.value = '';
    clearResult();
    discoveryPage=null;observations = [];
    observationSelect.replaceChildren(); observationSelect.value = ''; unavailableList.replaceChildren();
    savedStatus.textContent = accountId ? '账户已变化，请手动读取当前账户的已保存记录。' : '当前账户身份未确认，无法读取已保存记录。';
    validationMessage = '';
    status.textContent = accountId
      ? '账户已变化，等待当前账户的来源目录；旧账户结果已清除。'
      : '当前账户身份未确认；历史行情请求已停用，原结果已清除。';
    updateButton();
  }

  function configuredSelection() {
    return records.find((source) => source.provider_id === selectedProvider) || null;
  }

  function requestIsValid() {
    try {
      buildConfiguredHistoryRequest({
        providerId: selectedProvider,
        symbol: symbolInput.value,
        start: startInput.value,
        end: endInput.value,
        interval: intervalSelect?.value || '1d',
      });
      validationMessage = '';
      return true;
    } catch (error) {
      const code = safeCode(error?.message);
      const labels = {
        CONFIGURED_MINUTE_SAME_DAY_REQUIRED: '一分钟行情需要开始和结束日期为同一天。',
        CONFIGURED_HISTORY_DATE_RANGE_INVALID: '请选择有效日期范围，结束日期不能早于开始日期，且跨度须小于 366 天。',
        CONFIGURED_HISTORY_SYMBOL_INVALID: '请填写来源支持的证券代码，例如 600000.SH。',
        CONFIGURED_MINUTE_PROVIDER_UNSUPPORTED: '当前来源不支持一分钟行情。',
      };
      validationMessage = `${labels[code] || '请检查来源、证券代码、日期和频率。'}${code ? `（${code}）` : ''}`;
      return false;
    }
  }

  function updateButton() {
    linkedRead.disabled=busy || !discoveryActive || !linkedObservation || !accountId || linkedObservation.account_id!==accountId || linkedAccountGeneration!==accountGeneration;
    linkedRead.hidden=!linkedObservation;
    if (linkedObservation) linkedStatus.textContent=`研究引用待核对：${linkedObservation.symbol} · ${linkedObservation.observation_id}。${accountId ? '点击才读取当前账户原记录；不会连接提供方，引用不构成授权。' : '当前账户身份未确认，无法读取。'}`;

    let discoveryValid = true;
    if (recordKind.value === 'RAW_OBSERVATION') {
      try { minuteWindow(symbolInput.value,startInput.value,endInput.value); }
      catch { discoveryValid = false; }
    }
    recordKind.disabled = !accountId;
    listButton.disabled = busy || !accountId || !discoveryValid || recordKind.value==='RAW_OBSERVATION' && !discoveryActive;
    nextPageButton.hidden=recordKind.value!=='RAW_OBSERVATION';
    nextPageButton.disabled=busy || !accountId || !discoveryActive || !discoveryValid || !discoveryPage?.next_cursor || discoveryPage?.restart_only===true || recordKind.value!=='RAW_OBSERVATION';
    observationSelect.disabled = busy || !accountId || !observations.length;
    readButton.disabled = busy || !accountId || recordKind.value==='RAW_OBSERVATION' && !discoveryActive || !observations.some(item => item.observation_id === observationSelect.value);
    if (intervalSelect) {
      intervalSelect.disabled = selectedProvider !== 'IFIND';
      if (selectedProvider !== 'IFIND') intervalSelect.value = '1d';
      submitButton.textContent = intervalSelect.value === '1m' ? '获取 iFinD 一分钟行情' : '查询真实日线';
    }
    const previousValidation = validationMessage;
    const canValidate = Boolean(accountId && catalogReady && configuredSelection());
    let reportValid=false;
    try {buildReportQuery(symbolInput.value,startInput.value,endInput.value,reportType.value);reportValid=true;}catch {}
    reportButton.disabled=reportBusy || !discoveryActive || !canValidate || selectedProvider!=='IFIND' || !reportValid;
    const valid = canValidate && requestIsValid();
    submitButton.disabled = busy || !valid;
    rawButton.disabled = rawBusy || busy || !valid || selectedProvider !== 'IFIND' || intervalSelect?.value !== '1m';
    const selected=activeSecurity();let selectedValid=false;
    if (selected) { try { minuteWindow(selected.symbol,startInput.value,endInput.value);selectedValid=true; } catch {} }
    rawButton.disabled ||= securityBusy;
    observationButton.disabled = rawBusy || busy || securityBusy || !canValidate || selectedProvider!=='IFIND' || intervalSelect?.value!=='1m' || !(selectedValid||valid);
    securitySearch.disabled=busy || rawBusy || securityBusy || !canValidate || selectedProvider!=='IFIND' || !validSecurityQuery(securityInput.value);
    securitySelect.disabled=securityBusy || !accountId || !securityCandidates.length;
    if (!busy && canValidate && !valid) status.textContent = validationMessage;
    else if (!busy && valid && previousValidation && status.textContent === previousValidation) {
      status.textContent = '请求参数已就绪；点击查询后才会连接提供方，不会自动请求。';
    }
  }

  function clearResult() {
    result.replaceChildren();
  }

  function retainDiscoveryForRelease() {
    discoveryPage=discoveryPage?.next_cursor && discoveryPage.accountId===accountId && discoveryPage.accountGeneration===accountGeneration
      ? {...discoveryPage,restart_only:true} : null;
    if (recordKind.value==='RAW_OBSERVATION') {
      observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();
    }
  }

  function stopPendingRequest(message) {
    if (!busy) return;
    requestSequence += 1;
    controller?.abort();
    controller = null;
    busy = false;
    status.textContent = `${message}。服务端可能仍在完成已提交的请求；旧结果将被忽略。`;
    savedStatus.textContent = '操作上下文已变化；旧返回不会显示，请按当前选择重新读取。';
    updateButton();
  }

  function updateSources(nextRecords, ready) {
    const previousProvider = selectedProvider;
    const previousSignature = selectedSourceSignature;
    const historyRecords = Array.isArray(nextRecords) ? nextRecords.filter((source) => isRecord(source)
      && SUPPORTED_HISTORY_PROVIDERS.has(source.provider_id)) : [];
    historyConfigUnreadable = historyRecords.some((source) => Boolean(source.configuration_error));
    records = eligibleSources(historyRecords);
    const previouslyReady = catalogReady;
    catalogReady = ready === true && Boolean(accountId);
    if (!accountId) records = [];
    providerSelect.replaceChildren();
    const hasFreeRecord = historyRecords.some((source) => FREE_HISTORY_PROVIDERS.has(source.provider_id));
    const placeholder = node('option', '', records.length
      ? '选择已配置来源'
      : hasFreeRecord
        ? '未发现可用的免费日线或已保存凭据来源'
        : '未发现已保存凭据的 TuShare / iFinD / HiThink 配置');
    placeholder.value = '';
    providerSelect.append(placeholder);
    for (const source of records) {
      const label = text(source.display_name, 96) || source.provider_id;
      const free = FREE_HISTORY_PROVIDERS.has(source.provider_id);
      const option = node('option', '', `${source.provider_id} · ${label}（${free ? '免费 · 无需凭据' : '使用已保存凭据'}）`);
      option.value = source.provider_id;
      providerSelect.append(option);
    }
    selectedProvider = records.some((source) => source.provider_id === previousProvider)
      ? previousProvider : records[0]?.provider_id || '';
    providerSelect.value = selectedProvider;
    const currentRecord = configuredSelection();
    const currentSignature = sourceSignature(currentRecord);
    selectedSourceSignature = currentSignature;
    const configurationChanged = previousProvider !== selectedProvider || previousSignature !== currentSignature;
    if (configurationChanged || !catalogReady) {
      clearReports();
      invalidateSecurity('来源配置状态已变化，原检索选择已清除。');
      clearRawLiquidity();
      stopPendingRequest(configurationChanged ? '已配置来源发生变化' : '来源目录暂时无法确认');
      clearResult();
    }
    if (!accountId) {
      status.textContent = '当前账户身份未确认；不会发送历史行情请求或显示前一账户结果。';
    } else if (!catalogReady) {
      status.textContent = '已配置来源目录状态未知；请等待设置页刷新。本面板不会自动连接提供方。';
    } else if (!records.length && historyConfigUnreadable) {
      status.textContent = hasFreeRecord
        ? '免费日线或 TuShare / iFinD / HiThink 配置状态无法读取；不会猜测配置，也未发起外部请求。'
        : 'TuShare / iFinD / HiThink 配置或凭据状态无法读取；不会猜测配置，也未发起外部请求。';
    } else if (!records.length) {
      status.textContent = hasFreeRecord
        ? '未发现可用的免费日线或带已保存凭据的 TuShare / iFinD / HiThink 配置；请先在上方数据源设置中检查配置。'
        : '未发现带已保存凭据的 TuShare / iFinD / HiThink 配置；请先在上方数据源设置中保存配置。';
    } else if (selectedProvider && (configurationChanged || !previouslyReady)) {
      status.textContent = FREE_HISTORY_PROVIDERS.has(selectedProvider)
        ? '已读取免费日线来源状态。只有点击获取按钮才会请求服务端；免费项仅支持 1d / RAW。'
        : '已读取来源配置状态。只有点击获取按钮才会请求服务端；一分钟行情需选择同一天。';
    }
    updateButton();
  }

  async function readSavedObservation(operation, next=false) {
    if (busy || !accountId) return;
    const selected = observations.find(item => item.observation_id === observationSelect.value);
    if (operation === 'read' && !selected) return;
    const sixFields = recordKind.value === 'RAW_OBSERVATION';
    if (!sixFields && recordKind.value !== 'PRICE_ONLY') return;
    if (sixFields && !discoveryActive || next && (!sixFields || !discoveryPage?.next_cursor || discoveryPage.restart_only===true)) return;
    let filter = null;
    if (sixFields && operation === 'list') {
      try { filter = minuteWindow(symbolInput.value,startInput.value,endInput.value); }
      catch { savedStatus.textContent='同次六字段目录需要上方有效沪深或北交所证券及同一天日期；只查本地记录，不需要当前凭据。';return; }
    }
    const previous=next ? discoveryPage : null;
    const closing=sixFields && operation==='list' && !next ? discoveryPage : null;
    if (previous && (previous.accountId!==accountId || previous.accountGeneration!==accountGeneration
        || JSON.stringify(previous.filter)!==JSON.stringify(filter))) return;
    const kind = recordKind.value;
    const request = sixFields ? operation === 'list'
      ? {symbol:filter.symbol,start:filter.start,end:filter.end,...(previous?{cursor:previous.next_cursor}:{})}
      : {observation_id:selected.observation_id}
      : { provider_id: 'IFIND', interval: '1m', operation, ...(operation === 'read' ? { observation_id: selected.observation_id } : {}) };
    const requestAccount = accountId, requestGeneration = accountGeneration;
    const inputSignature=()=>JSON.stringify([symbolInput.value,startInput.value,endInput.value,intervalSelect?.value]);
    const requestInputs=inputSignature();
    const requestId = ++requestSequence;
    const requestController = new AbortController();
    controller = requestController; busy = true;
    const isCurrent = () => requestSequence === requestId && controller === requestController
      && accountId === requestAccount && accountGeneration === requestGeneration && Boolean(accountId) && recordKind.value === kind
      && (!sixFields || discoveryActive && inputSignature()===requestInputs)
      && (!filter || (()=>{try {return JSON.stringify(minuteWindow(symbolInput.value,startInput.value,endInput.value))===JSON.stringify(filter);}catch{return false;}})());
    clearResult();
    if (operation === 'list') {
      observations = []; observationSelect.replaceChildren(); observationSelect.value = '';
      unavailableList.replaceChildren();
    }
    savedStatus.textContent = operation === 'list' ? '正在读取当前账户已保存记录目录，不连接提供方…' : '正在读取所选原始记录，不连接提供方…';
    updateButton();
    try {
      if (closing?.next_cursor && closing.accountId===requestAccount && closing.accountGeneration===requestGeneration) {
        discoveryPage={...closing,restart_only:true};
        savedStatus.textContent='正在释放本账户上一轮本地目录读取；不会连接提供方…';
        const released=await postRequest('/api/workbench/minute_observation_discovery_close',{cursor:closing.next_cursor},
          {signal:requestController.signal,timeoutMs:CONFIGURED_HISTORY_TIMEOUT_MS});
        if (!isCurrent()) return;
        if (!isRecord(released) || released.account_id!==requestAccount || released.read_only!==true
            || ![0,1].includes(released.closed) || released.pending!==0) {
          savedStatus.textContent='上一轮本地扫描释放尚未确认，未开始新扫描。请手动重试，或等待 10 分钟空闲回收后重新读取。';return;
        }
      }
      if (sixFields && operation==='list') discoveryPage=previous ? {...previous,restart_only:true} : null;
      const path=sixFields ? operation==='list' ? '/api/workbench/minute_observation_discovery_page' : '/api/workbench/minute_observation_read_only'
        : '/api/workbench/configured_history_fetch';
      const response = await postRequest(path, request,
        { signal: requestController.signal, timeoutMs: CONFIGURED_HISTORY_TIMEOUT_MS });
      if (!isCurrent()) return;
      if (sixFields) {
        if (operation === 'list') {
          if (!validStoredObservationDirectory(response,filter,requestAccount,previous)) {
            savedStatus.textContent='同次六字段目录的筛选、身份或有界范围无法确认，未显示记录。';return;
          }
          discoveryPage={filter,accountId:requestAccount,accountGeneration:requestGeneration,next_cursor:response.next_cursor,
            discovery_id:response.discovery_id,page_number:response.page_number,scanned_total:response.scanned_total};
          observations=response.observations.slice();
          const placeholder=node('option','',observations.length?'请选择精确的六字段观察':'本次有界目录未找到可读六字段观察');placeholder.value='';observationSelect.append(placeholder);
          for (const item of observations) {
            const option=node('option','',`同次六字段 · ${item.provider_id} · ${item.symbol} · ${item.requested_start} 至 ${item.requested_end} · ${item.bar_count} 条 · 原取得时间 ${item.retrieved_at}`);
            option.value=item.observation_id;observationSelect.append(option);
          }
          observationSelect.value='';
          for (const item of response.unavailable) unavailableList.append(node('li','',`${item.observation_id} · 原观察不可读取 · ${item.code}`));
          savedStatus.textContent=`本地目录第 ${response.page_number} 页：本页检查 ${response.scanned_count}/${response.scan_limit} 项，累计检查 ${response.scanned_total} 项，显示 ${observations.length} 条六字段观察；不可读取 ${response.unavailable.length} 项。${response.truncated?'仍有后续范围，可明确点击下一页；':'本次枚举没有后续游标；'}这不是完整历史或最新记录证明。目录仅检查元数据，不是固定快照；10 分钟空闲后游标可能失效。记录原来源修订不代表当前配置。`;
        } else {
          const actual=response?.observation;
          const identityFields=['observation_id','dataset_id','content_digest','response_sha256','provider_id','symbol','interval','requested_start','requested_end','retrieved_at','acquired_at_start','bar_count','source_revision','source_revision_status','evidence_class'];
          const original={provider_id:'IFIND',symbol:selected.symbol,start:selected.requested_start,end:selected.requested_end};
          const securityMatches = (actual?.security===undefined && selected.security===undefined) || (isRecord(actual?.security) && isRecord(selected.security)
            && Object.keys(selected.security).every(key=>actual.security[key]===selected.security[key]));
          if (response?.account_id!==requestAccount || response?.read_only!==true || !validStoredObservationSummary(actual) || !securityMatches || identityFields.some(field=>actual[field]!==selected[field])
              || !validMinuteObservation(response,original,sourceRevision(selected))) {
            savedStatus.textContent='六字段原记录与所选目录身份、字段或资格不一致；未显示，不改读其他记录。';return;
          }
          renderMinuteObservation(result,response,sourceRevision(selected));
          result.append(node('p','field-hint',`以上为当前账户本地保存记录的只读重放，没有连接提供方。记录原来源修订：${selected.source_revision_status} · ${selected.source_revision || '未追踪'}。采集时间为原本机记录，不是当前配置或本次重新获取。`));
          savedStatus.textContent='已从本地只读加载所选同次六字段观察；未重新获取或保存，UNKNOWN/UNVERIFIED 与未授权边界保持。';
        }
        return;
      }
      if (operation === 'list') {
        if (!isRecord(response) || response.provider_id !== 'IFIND' || response.interval !== '1m'
            || response.paper_data_eligible !== false || response.execution_authority !== false
            || !Array.isArray(response.observations) || !response.observations.every(validPriceObservation)
            || new Set(response.observations.map(item => item.observation_id)).size !== response.observations.length) {
          savedStatus.textContent = '已保存记录目录的身份或格式无法确认，未显示记录。';
          return;
        }
        observations = response.observations.slice();
        const placeholder = node('option', '', observations.length ? '请选择精确记录' : '当前账户没有可读取的一分钟价格记录');
        placeholder.value = ''; observationSelect.append(placeholder);
        for (const item of observations) {
          const option = node('option', '', `${item.provider_id} · ${item.symbol} · ${item.requested_start} 至 ${item.requested_end} · ${item.bar_count} 条 · 保存于 ${item.retrieved_at}`);
          option.value = item.observation_id; observationSelect.append(option);
        }
        observationSelect.value = '';
        const hasUnavailableDto = ['unavailable', 'unavailable_count', 'unavailable_truncated']
          .some(key => Object.prototype.hasOwnProperty.call(response, key));
        const unavailable = response.unavailable;
        const count = response.unavailable_count;
        const validUnavailable = Array.isArray(unavailable) && unavailable.length <= 100
          && Number.isSafeInteger(count) && count >= 0
          && unavailable.length === Math.min(count, 100)
          && response.unavailable_truncated === (count > 100)
          && unavailable.every(item => isRecord(item)
            && typeof item.dataset_id === 'string' && /^mrd_[0-9a-f]{32}$/.test(item.dataset_id)
            && Boolean(safeCode(item.code)) && ['UNKNOWN', 'IFIND_MINUTE_PRICE_ONLY'].includes(item.evidence_class))
          && new Set(unavailable.map(item => item.dataset_id)).size === unavailable.length
          && unavailable.every(item => !observations.some(row => row.observation_id === item.dataset_id));
        if (hasUnavailableDto && validUnavailable) {
          for (const item of unavailable) {
            const kind = item.evidence_class === 'IFIND_MINUTE_PRICE_ONLY' ? '价格记录' : '类型无法确认';
            unavailableList.append(node('li', '', `${item.dataset_id} · ${kind} · ${item.code}`));
          }
          savedStatus.textContent = `已读取 ${observations.length} 条可用价格记录索引；${count} 条记录暂不可用${count > 100 ? '（仅列前 100 条）' : ''}。不可用记录不能选择或读取；来源真实性与使用权未核验。`;
        } else if (hasUnavailableDto) {
          savedStatus.textContent = `已读取 ${observations.length} 条可用价格记录索引；其他记录的可用状态无法确认。`;
        } else {
          savedStatus.textContent = observations.length ? `已读取 ${observations.length} 条价格记录索引，请选择后读取；来源真实性与使用权未核验。` : '当前账户没有已保存的一分钟价格记录。';
        }
      } else {
        const actual = response?.price_observation;
        const exact = validPriceObservation(actual) && actual.observation_id === selected.observation_id
          && actual.content_digest === selected.content_digest && actual.symbol === selected.symbol
          && actual.requested_start === selected.requested_start && actual.requested_end === selected.requested_end
          && actual.bar_count === selected.bar_count && actual.retrieved_at === selected.retrieved_at;
        if (!exact || response.cache_status !== 'STORED_PRICE_ONLY') {
          savedStatus.textContent = '所选分钟记录与返回的原始身份不一致，未显示数据；请重新读取目录。';
          return;
        }
        const originalRequest = {provider_id:'IFIND',symbol:selected.symbol,interval:'1m',adjust:'raw',start:selected.requested_start,end:selected.requested_end};
        const understood = renderResult(result, response, originalRequest);
        savedStatus.textContent = understood ? '已只读加载所选原始分钟价格记录；没有连接提供方，也未授予模型或撮合资格。' : '所选分钟记录返回不完整或身份不匹配，未确认可用性。';
        status.textContent = understood ? `所选记录：${selected.symbol} · ${selected.requested_start} 至 ${selected.requested_end}。` : '已保存分钟记录无法确认。';
      }
    } catch (error) {
      if (!isCurrent()) return;
      if (sixFields && operation==='list' && !closing?.next_cursor) discoveryPage=null;
      savedStatus.textContent = `已保存记录读取未完成：${requestErrorCode(error)}。不会改读其他记录或自动联网。${sixFields && operation==='list' ? '请明确重新查看保存记录；扫描释放失败时可在 10 分钟空闲回收后重试。' : ''}`;
    } finally {
      if (isCurrent()) { controller = null; busy = false; updateButton(); }
    }
  }
  linkedRead.addEventListener('click',async()=>{
    const reference=linkedObservation,owner=accountId,generation=accountGeneration;
    if (busy || !discoveryActive || !reference || !owner || reference.account_id!==owner || linkedAccountGeneration!==generation) return;
    recordKind.value='RAW_OBSERVATION';
    retainDiscoveryForRelease();
    observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();
    const sequence=++requestSequence,abort=new AbortController();controller=abort;busy=true;
    const current=()=>sequence===requestSequence && controller===abort && linkedObservation===reference
      && discoveryActive && accountId===owner && accountGeneration===generation && linkedAccountGeneration===generation;
    clearResult();savedStatus.textContent='正在按研究引用核对原本地观察；不读取目录、不连接提供方…';updateButton();
    try {
      const response=await postRequest('/api/workbench/minute_observation_read_only',
        {observation_id:reference.observation_id},
        {signal:abort.signal,timeoutMs:CONFIGURED_HISTORY_TIMEOUT_MS});
      if (!current()) return;
      const actual=response?.observation;
      if (response?.account_id!==owner || response?.read_only!==true || !validStoredObservationSummary(actual) || actual.observation_id!==reference.observation_id
          || actual.content_digest!==reference.content_digest || actual.symbol!==reference.symbol
          || !validMinuteObservation(response,{provider_id:'IFIND',symbol:reference.symbol,start:actual.requested_start,end:actual.requested_end},sourceRevision(actual))) {
        savedStatus.textContent='研究引用与原记录的证券、摘要、字段或资格不一致，未显示；不会改读其他记录。';return;
      }
      renderMinuteObservation(result,response,sourceRevision(actual));
      result.append(node('p','field-hint','已按当前账户研究引用逐项核对原观察；仅本地冷读取，没有连接提供方或启动模型、订单。历史保存不构成当前使用授权。'));
      savedStatus.textContent='原分钟观察与研究引用一致，已只读显示完整原记录；未重新获取或保存。';
    } catch(error) {
      if (current()) savedStatus.textContent=`原研究引用无法读取：${requestErrorCode(error)}。结果未知，不回退目录或其他记录，不自动重试。`;
    } finally { if (current()) {controller=null;busy=false;updateButton();} }
  });
  globalThis.addEventListener?.('hashchange',()=>{
    if (!globalThis.location?.hash?.startsWith('#ifind-observation=') && !linkedObservation) return;
    stopPendingRequest('研究引用已变化');retainDiscoveryForRelease();clearResult();
    linkedObservation=observationFragment(globalThis.location.hash);linkedAccountGeneration=null;
    if (linkedObservation && accountId && linkedObservation.account_id===accountId) linkedAccountGeneration=accountGeneration;
    else if (accountId) linkedObservation=null;
    linkedStatus.textContent=linkedObservation?'研究引用待手动核对。':'研究引用格式或账户无法核对，已拒绝定位。';updateButton();
    savedControls.scrollIntoView?.({block:'start'});
  });
  globalThis.addEventListener?.('pagehide',()=>{
    clearReports('页面已离开，旧公告请求与结果已失效；不会自动重新查询。');
    discoveryActive=false;discoveryPage=null;
    if (recordKind.value==='RAW_OBSERVATION') {
      stopPendingRequest('页面已离开');observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();clearResult();
      savedStatus.textContent='页面已离开，原扫描引用已清除；未完成的扫描将在空闲后回收。';
    }
    updateButton();
  });
  globalThis.addEventListener?.('pageshow',()=>{discoveryActive=true;updateButton();});
  recordKind.addEventListener('change', () => {
    retainDiscoveryForRelease();
    stopPendingRequest('已切换保存记录类型');observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();clearResult();
    savedStatus.textContent=recordKind.value==='RAW_OBSERVATION'
      ? '只查本地同次六字段观察：使用上方证券及同日日期筛选；不依赖当前凭据，不自动连接提供方。'
      : '只查本地价格记录；点击查看后才读取目录。';updateButton();
  });
  listButton.addEventListener('click', () => readSavedObservation('list'));
  nextPageButton.addEventListener('click',()=>readSavedObservation('list',true));
  readButton.addEventListener('click', () => readSavedObservation('read'));
  observationSelect.addEventListener('change', () => {
    stopPendingRequest('已选择其他分钟记录');
    clearResult(); updateButton();
    savedStatus.textContent = '选择已变化；点击读取后才会显示该精确记录。';
  });

  function providerChanged() {
    clearReports();
    retainDiscoveryForRelease();
    invalidateSecurity();
    clearRawLiquidity();
    stopPendingRequest('已切换历史来源');
    selectedProvider = providerSelect.value;
    selectedSourceSignature = sourceSignature(configuredSelection());
    clearResult();
    status.textContent = selectedProvider
      ? '来源已切换；尚未请求外部数据。'
      : '请选择历史来源。';
    updateButton();
  }

  providerSelect.addEventListener('change', providerChanged);

  for (const input of [symbolInput, startInput, endInput, intervalSelect].filter(Boolean)) {
    input.addEventListener('input', () => {
      clearReports();
      retainDiscoveryForRelease();
      invalidateSecurity();
      clearRawLiquidity();
      stopPendingRequest('请求参数已修改');
      if (recordKind.value==='RAW_OBSERVATION') { observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();savedStatus.textContent='目录筛选参数已变化；请手动重新读取本地目录。'; }
      clearResult();
      updateButton();
    });
    input.addEventListener('change', () => {
      clearReports();
      retainDiscoveryForRelease();
      invalidateSecurity();
      clearRawLiquidity();
      stopPendingRequest('请求参数已修改');
      if (recordKind.value==='RAW_OBSERVATION') { observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();savedStatus.textContent='目录筛选参数已变化；请手动重新读取本地目录。'; }
      clearResult();
      updateButton();
    });
  }

  securityInput.addEventListener('input',()=>{invalidateSecurity();clearRawLiquidity();updateButton();});
  securitySelect.addEventListener('change',()=>{
    clearReports();
    retainDiscoveryForRelease();
    const candidate=securityCandidates.find(item=>item.symbol===securitySelect.value);
    clearRawLiquidity();stopPendingRequest('已明确选择其他证券');clearResult();
    observations=[];observationSelect.replaceChildren();observationSelect.value='';unavailableList.replaceChildren();
    securitySelection=null;
    if (candidate && accountId && catalogReady && selectedProvider==='IFIND' && securityInput.value===securityQuery) {
      symbolInput.value=candidate.symbol;
      securitySelection={...candidate,query:securityQuery,generation:securitySequence,accountId,accountGeneration,signature:selectedSourceSignature};
      securityStatus.textContent=`已明确选择 ${candidate.name} · ${candidate.symbol}；同次观察请求将由服务器重新检索核对，不代表行情、模型或交易权限。`;
    }
    updateButton();
  });
  securitySearch.addEventListener('click',async()=>{
    if (busy || rawBusy || securityBusy || !accountId || !catalogReady || selectedProvider!=='IFIND' || !configuredSelection() || !validSecurityQuery(securityInput.value)) return;
    const query=securityInput.value, owner=accountId, generation=accountGeneration, signature=selectedSourceSignature, binding=sourceRevision(configuredSelection());
    invalidateSecurity();clearRawLiquidity();const sequence=securitySequence,abort=new AbortController();securityController=abort;securityBusy=true;
    const current=()=>sequence===securitySequence && securityController===abort && owner===accountId && generation===accountGeneration
      && catalogReady && selectedProvider==='IFIND' && signature===selectedSourceSignature && query===securityInput.value;
    securityStatus.textContent='正在检索提供方候选；返回后需明确选择，不会自动获取行情。';updateButton();
    try {
      const response=await postRequest('/api/workbench/configured_history_fetch',{provider_id:'IFIND',operation:'search_security',query,
        ...(binding.status==='TRACKED'?{expected_source_revision:binding.revision}:{})},{signal:abort.signal,timeoutMs:CONFIGURED_HISTORY_TIMEOUT_MS});
      if (!current()) return;
      const actual=sourceRevision(response?.source), source=response?.source;
      const exact=isRecord(response) && response.provider_id==='IFIND' && response.operation==='search_security' && response.query===query
        && response.cache_status==='NOT_STORED' && response.model_input_authorized===false && response.paper_data_eligible===false && response.execution_authority===false
        && isRecord(source) && source.provider_id==='IFIND' && source.provider_contract_id==='ifind_security_search' && source.upstream==='THS_QUANTAPI_GET_ENTITIES'
        && source.endpoint==='/ds_service_basic/api/v1/get_entities' && source.market==='A股' && source.query===query && source.rights_status==='UNKNOWN'
        && typeof source.retrieved_at==='string' && Number.isFinite(Date.parse(source.retrieved_at)) && actual.status!=='UNVERIFIED'
        && (binding.status==='TRACKED'?actual.status==='TRACKED'&&actual.revision===binding.revision:binding.status==='UNVERIFIED'||actual.status===binding.status)
        && Array.isArray(response.candidates) && response.candidates.length<=20 && response.candidates.every(item=>isRecord(item)
          && typeof item.name==='string' && item.name.trim() && Array.from(item.name).length<=128 && /^\d{6}\.(SH|SZ|BJ)$/.test(item.symbol))
        && new Set(response.candidates.map(item=>item.symbol)).size===response.candidates.length
        && (source.status==='UNAVAILABLE'?response.candidates.length===0&&Boolean(safeCode(response.error_code))
          : response.error_code===null && (source.status==='OK'?response.candidates.length>0:source.status==='NO_MATCH'&&response.candidates.length===0));
      if (!exact) {securityStatus.textContent='候选身份、来源修订或范围无法确认，未显示结果。';return;}
      securityCandidates=response.candidates.map(({name,symbol})=>({name,symbol}));securityQuery=query;
      const placeholder=node('option','',securityCandidates.length?'请明确选择原候选':'未返回可选证券');placeholder.value='';securitySelect.append(placeholder);securitySelect.value='';
      for(const candidate of securityCandidates){const option=node('option','',`${candidate.name} · ${candidate.symbol}`);option.value=candidate.symbol;securitySelect.append(option);}
      securityStatus.textContent=source.status==='UNAVAILABLE'?`证券检索不可用：${response.error_code}。不会自动重试。`:securityCandidates.length
        ? `已读取 ${securityCandidates.length} 个候选，请明确选择。${binding.status==='TRACKED'?'':'来源配置变更无法核验；仅本次手动检索。'}`:'本次没有匹配证券；不会猜测代码或改用其他来源。';
    }catch(error){if(current())securityStatus.textContent=`证券检索未完成：${requestErrorCode(error)}。不会自动重试。`;}
    finally{if(current()){securityBusy=false;securityController=null;updateButton();}}
  });

  async function requestMinuteOperation(operation) {
    if (rawBusy || busy || securityBusy || !accountId || !catalogReady || !configuredSelection()
        || selectedProvider !== 'IFIND' || intervalSelect?.value !== '1m') return;
    const selected = operation==='minute_observation' ? activeSecurity() : null;
    let original;
    try { original = selected ? minuteWindow(selected.symbol,startInput.value,endInput.value) : buildConfiguredHistoryRequest({providerId:selectedProvider, symbol:symbolInput.value,
      start:startInput.value, end:endInput.value, interval:intervalSelect.value}); }
    catch { rawStatus.textContent = '请先选择有效沪深证券及同一天的一分钟窗口。'; updateButton(); return; }
    const binding = sourceRevision(configuredSelection());
    const request = {provider_id:'IFIND', operation, symbol:original.symbol, start:original.start, end:original.end,
      ...(selected ? {security_query:selected.query} : {}),
      ...(binding.status === 'TRACKED' ? {expected_source_revision:binding.revision} : {})};
    const sequence = ++rawSequence, owner = accountId, generation = accountGeneration, signature = selectedSourceSignature;
    const parameters = [symbolInput.value, startInput.value, endInput.value, intervalSelect.value];
    const abort = new AbortController(); rawController = abort; rawBusy = true;
    const current = () => sequence === rawSequence && rawController === abort && accountId === owner && accountGeneration === generation
      && Boolean(accountId) && catalogReady && selectedProvider === 'IFIND' && selectedSourceSignature === signature
      && (!selected || activeSecurity() === selected)
      && parameters.every((value, index) => value === [symbolInput.value, startInput.value, endInput.value, intervalSelect.value][index]);
    const full = operation === 'minute_observation';
    rawResult.replaceChildren(); rawStatus.textContent = full ? '正在获取并保存同次六字段；未确认完成前不能推断已保存，不会自动重试。' : '正在手动读取原始分钟量额；单位尚未核验，不会自动重试。'; updateButton();
    try {
      const response = await postRequest('/api/workbench/configured_history_fetch', request,
        {signal:abort.signal, timeoutMs:CONFIGURED_HISTORY_TIMEOUT_MS});
      if (!current()) return;
      if (full ? !validMinuteObservation(response, request, binding) : !validRawLiquidity(response, request, binding)) {
        rawStatus.textContent = full ? '同次观察的证券、时间、来源、修订、六字段或保存身份无法确认；未显示数据，保存状态未知。' : '原始量额的证券、时间、来源、修订、字段或资格边界无法确认；未显示返回数据。'; return;
      }
      if (full) {
        renderMinuteObservation(rawResult,response,binding);
        rawStatus.textContent = '已核对同次六字段原始观察的保存回执；单位、时点、使用权与模型/成交资格仍未核验。可在已保存记录区选择同次六字段并手动读取目录。';
        return;
      }
      renderRawLiquidity(rawResult, response, binding);
      rawStatus.textContent = response.source.status === 'UNAVAILABLE' ? '原始量额读取不可用，原原因见下方；不会自动重试。'
        : '原始量额只读响应已显示；单位仍未知，不代表可供模型或成交使用。';
    } catch (error) {
      if (!current()) return;
      rawStatus.textContent = full ? `同次观察获取/保存未确认：${requestErrorCode(error)}。服务端可能已保存原记录；不会自动重试或声称未保存。` : `原始量额读取未完成：${requestErrorCode(error)}。未改动价格记录，不会自动重试。`;
    } finally { if (current()) { rawController = null; rawBusy = false; updateButton(); } }
  }
  rawButton.addEventListener('click', () => requestMinuteOperation('minute_raw_liquidity'));
  observationButton.addEventListener('click', () => requestMinuteOperation('minute_observation'));

  form.addEventListener('submit', async (event) => {
    event.preventDefault?.();
    if (busy || !accountId || !catalogReady || !configuredSelection()) return;
    let request;
    try {
      request = buildConfiguredHistoryRequest({
        providerId: selectedProvider,
        symbol: symbolInput.value,
        start: startInput.value,
        end: endInput.value,
        interval: intervalSelect?.value || '1d',
      });
    } catch (error) {
      status.textContent = safeCode(error?.message) || '请检查来源、证券代码和日期范围。';
      updateButton();
      return;
    }
    const binding = ['IFIND', 'HITHINK_FINANCE_API', 'EFINANCE', 'AKSHARE', 'BAOSTOCK'].includes(request.provider_id)
      ? sourceRevision(configuredSelection()) : null;
    if (binding?.status === 'TRACKED') request.expected_source_revision = binding.revision;
    const requestId = ++requestSequence;
    const requestAccount = accountId;
    const requestGeneration = accountGeneration;
    const requestController = new AbortController();
    controller = requestController;
    const isCurrent = () => requestId === requestSequence && controller === requestController
      && accountId === requestAccount && accountGeneration === requestGeneration
      && Boolean(accountId) && catalogReady;
    busy = true;
    clearResult();
    status.textContent = '正在查询 ' + request.provider_id + ' ' + request.symbol + ' 的 RAW '
      + (request.interval === '1m' ? '一分钟行情' : '日线（非实时）') + '；不会自动重试。';
    updateButton();
    try {
      const response = await postRequest('/api/workbench/configured_history_fetch', request, {
        signal: requestController.signal,
        timeoutMs: CONFIGURED_HISTORY_TIMEOUT_MS,
      });
      if (!isCurrent()) return;
      if (binding) {
        const actualBinding = sourceRevision(response?.source);
        if ((binding.status === 'TRACKED' && (actualBinding.status !== 'TRACKED' || actualBinding.revision !== binding.revision))
            || (binding.status !== 'TRACKED' && binding.status !== 'UNVERIFIED' && actualBinding.status !== binding.status)) {
          status.textContent = '来源配置版本与本次请求不一致；旧结果未显示，请重新读取当前来源。';
          return;
        }
      }
      const understood = renderResult(result, response, request);
      if (understood && binding && binding.status !== 'TRACKED') {
        result.append(node('p', 'field-hint is-warning', '来源配置变更无法核验；本次结果仅为手动只读观察，不能确认读取期间配置未变化。'));
      }
      if (!understood) {
        status.textContent = '服务端查询已返回，但缓存/资格响应不完整或格式未识别；未把结果标记为已缓存或获得其他资格。';
      } else if (request.interval === '1m') {
        status.textContent = response.rows.length
          ? response.cache_status === 'STORED_PRICE_ONLY'
            ? `已获取并保存 ${response.rows.length} 条一分钟价格记录；可手动查看已保存记录，量额单位仍未核验，不用于撮合。`
            : `已获取 ${response.rows.length} 条 iFinD 一分钟价格，但本次价格记录未保存；原因与量额单位缺口见下方。`
          : 'iFinD 本次未返回一分钟行情；请查看返回的日期与缺失信息。';
      } else if (response.cache_status === 'NOT_STORED') {
        status.textContent = request.provider_id === 'HITHINK_FINANCE_API'
          ? 'HiThink 手动只读日线查询已返回并显示；本次未写入原缓存，Paper 资格与执行授权均未改变。'
          : FREE_HISTORY_PROVIDERS.has(request.provider_id)
            ? '免费真实日线查询已返回并显示；本次未写入原缓存，模型输入、Paper 资格与执行授权均未改变。'
            : '抓取请求已返回，但服务端报告未写入原回测缓存；缺失成交字段的结果不可视为完整成交回测数据。';
      } else {
        status.textContent = '日线查询已返回并显示服务端缓存状态；缓存与模型、Paper、执行资格分别以实际回执为准。';
      }
    } catch (error) {
      if (!isCurrent()) return;
      const code = requestErrorCode(error);
      const authFailure = /AUTH|ACCESS|PERMISSION|LICENSE|LICENCE|CREDENTIAL|PROVIDER_REJECTED/i.test(code);
      status.textContent = authFailure
        ? '数据查询被服务端授权/许可检查拒绝：' + code + '。本页未显示凭据。'
        : '日线查询未完成：' + code + '。结果和缓存状态未确认；不会自动重试。';
    } finally {
      if (isCurrent()) {
        busy = false;
        controller = null;
        updateButton();
      }
    }
  });

  updateSources([], false);
  if (globalThis.location?.hash?.startsWith('#ifind-observation=')) savedControls.scrollIntoView?.({block:'start'});
  function selectProvider(providerId) {
    if (providerId === selectedProvider || !records.some(source => source.provider_id === providerId)) return;
    providerSelect.value = providerId;
    providerChanged();
  }

  return { updateSources, setAccountContext, selectProvider };
}
