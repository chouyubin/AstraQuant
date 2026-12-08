// Shared, read-only rendering for Paper research outcomes and follow-up state.
// This module consumes the authoritative Workbench payload and has no effects.

import { esc, num, sizingReasonText, when } from '../terminal/format.js';
import { dailyListingGuidance } from '../terminal/daily-listing-guidance.js';
import { dailySourceGuidance } from '../terminal/daily-source-guidance.js';

const ACTION_LABELS = {
  BUY: '买入候选', ADD: '加仓候选', REDUCE: '减仓候选', EXIT: '退出候选', HOLD: '观望',
};

function percentWeight(value) {
  return Number.isInteger(value) && value >= 0 && value <= 10000
    ? `${(value / 100).toFixed(2)}%`
    : '暂无目标仓位';
}

function weightOrDash(value) {
  return Number.isInteger(value) && value >= 0 && value <= 10000
    ? `${(value / 100).toFixed(2)}%`
    : '—';
}

function taskStatusText(status) {
  return ({ SUCCEEDED: '已完成', COMPLETED: '已完成', FAILED: '失败', SKIPPED: '已跳过',
    LIMITED_ANALYSIS: '有限分析', RUNNING: '运行中', PENDING: '等待中' })[status] || status || '未知';
}

function record(value) {
  return value && typeof value === 'object' && !Array.isArray(value) ? value : null;
}

function textList(values, empty = '记录未提供') {
  if (!Array.isArray(values)) return esc(empty);
  return values.length ? values.map(value => esc(typeof value === 'string' ? value : JSON.stringify(value))).join('、') : '无';
}

// Explanations are a read-only projection. Links open existing pages; none grant
// source rights, model-input rights, budget, clock trust, or execution authority.
const FOLLOWUP_LINKS = {
  source: ['/settings.html#data-source-title', '查看数据源设置'],
  model: ['/settings.html#model-config-title', '查看模型服务设置'],
  roles: ['/settings.html#team-model-config-title', '查看五角色模型设置'],
  usage: ['/settings.html#model-data-status', '查看用量状态'],
  gaps: ['/settings.html#settings-gap-list', '查看资源缺口'],
  snapshots: ['/data.html#snapshots', '查看本地快照'],
  research: ['/research.html#research-team-card', '查看研究状态'],
};

const FOLLOWUP_CAUSES = [
  {
    codes: ['TEAM_ROLE_CAPACITY_UNAVAILABLE'],
    title: '角色模型容量校验未通过',
    impact: '至少一个角色没有通过本轮模型容量校验，团队停在已保存的进度；不能据此认为五个角色均已完成。',
    next: '定位原团队记录，核对失败角色的预检原因，再查看五角色模型设置与资源缺口。当前记录不能证明模型调用已经发出。', links: ['roles', 'gaps'],
  },
  {
    codes: ['TEAM_ROLE_REQUEST_INDETERMINATE'],
    title: '角色请求结果尚未确认',
    impact: '原记录无法确认该角色请求的结果，团队研究未完成；调用与费用应以原请求记录为准。',
    next: '定位原团队记录，核对请求与用量状态，避免立即重复发送相同请求。', links: ['usage', 'roles'],
  },
  {
    codes: ['TEAM_ROLE_REQUEST_FAILED'],
    title: '角色请求失败',
    impact: '某个角色未取得合格结果，已保存的角色进度仍可查看，不能作为完整研究。',
    next: '定位原团队记录中的失败请求，再核对对应角色的模型服务与配置。', links: ['model', 'roles'],
  },
  {
    codes: ['TEAM_REQUIRED_EVIDENCE_UNAVAILABLE'],
    title: '团队所需证据不可用',
    impact: '本轮缺少团队要求的证据，研究被阻断；已有内容不能替代完整研究或交易意图。',
    next: '定位原团队记录，查看具体缺失领域和来源限制，再核对本地快照及数据源设置。', links: ['snapshots', 'source'],
  },
  {
    codes: ['TEAM_ROLE_BLOCKED'],
    title: '团队角色被阻断',
    impact: '原记录报告某个角色未能继续，本轮没有完成团队研究；仅凭此码无法确定具体阻断条件。',
    next: '定位原团队记录，查看角色状态、限制和原请求原因。', links: ['research', 'gaps'],
  },
  {
    codes: ['IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED'],
    title: '同花顺自动采集用途尚未获准',
    impact: '本次同花顺来源自动采集缺少可核验的用途依据；保存凭据或手动获取成功不能替代自动采集许可。',
    next: '查看数据源与资源缺口，由来源权利方和维护者核对自动采集用途及原绑定；不能靠等待或重复请求补齐许可。', links: ['source', 'gaps'],
  },
  {
    codes: ['IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED'],
    title: '北交所证券缺少原检索问题绑定',
    impact: '本批该证券没有可用的原证券检索问题，自动分钟采集不能仅凭北交所代码继续。',
    next: '核对原证券检索记录与本批运行绑定；单独填写证券代码或客户端声称已验证都不能替代服务器重新检索核对。', links: ['source', 'gaps'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS'],
    title: '正在继续检查北交所原查询',
    impact: '本轮只检查有界的一批保存记录，尚有目录项待检查；本批没有候选不代表历史记录不存在。',
    next: '后续轮次会在同一来源修订和时间范围内继续。若目录变化或续查过期，会按当前范围重新发现。', links: ['source', 'research'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_DISCOVERY_CHANGED', 'IFIND_SAVED_SECURITY_CURSOR_INVALID'],
    title: '北交所原查询续查需要重新开始',
    impact: '保存目录已变化，或原续查已过期、取消或与当前范围不符；本次未获得可确认结果。',
    next: '后续轮次按当前范围重新发现；不修改原记录，候选仍须再次向来源检索核对。', links: ['source', 'research'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_DISCOVERY_LIMIT'],
    title: '北交所原查询续查正在等待名额',
    impact: '当前其他证券正在进行有界续查，本证券本批尚未完成检查。',
    next: '后续轮次在名额释放后继续；这不表示历史记录不存在。', links: ['source', 'research'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_QUERY_NOT_FOUND'],
    title: '本次有界检查未找到可用的原证券查询',
    impact: '该证券暂时没有本轮可用的已保存查询候选；空结果或扫描截断都不能证明本地历史记录不存在。',
    next: '查看同一账户的保存记录和其他缺口；需要新候选时，在数据源设置中按名称检索并明确选择证券，再按原流程保存同次分钟观察。自动采集仍须重新核对来源与许可。', links: ['source', 'gaps'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_OUTSIDE_WINDOW'],
    title: '原查询记录在本次发现时间窗口外',
    impact: '有记录未落在本轮指定的历史发现窗口内，因此没有被本次查询选用；这不表示查询名称已失效或历史记录已被删除。',
    next: '查看原记录的采集时刻与本轮截止时间；如需更新，在原数据源界面明确检索并选择证券，不能靠修改记录时间使其通过。', links: ['source'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_AFTER_CUTOFF'],
    title: '原查询记录晚于本轮截止时间',
    impact: '该记录的检索或保存完成时间晚于本轮可信截止时间，本轮不能使用；不能将未来记录补入当前研究。',
    next: '核对本轮截止时间与原记录时刻，等待原调度在适当的后续轮次重新检查。', links: ['research', 'source'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_REVISION_MISMATCH', 'IFIND_SOURCE_REVISION_CHANGED'],
    title: '原查询记录与当前来源修订不符',
    impact: '旧记录所属来源配置与本轮要求不同，或配置在处理期间发生变化；不能沿用旧候选作为当前来源的证明。',
    next: '查看当前来源设置及原记录修订，按当前配置重新明确检索、选择并保存；不能仅凭凭据已配置就认定两次来源相同。', links: ['source'],
  },
  {
    codes: ['IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED'],
    title: '自动采集无法可靠核对来源修订',
    impact: '本次来源配置没有可核对的修订标识，自动采集不能使用旧记录推定当前绑定；明确手动获取的规则仍以原入口为准。',
    next: '查看数据源设置并请维护者核对受保护配置；外部环境变量变化不能被当作已追踪的来源修订。', links: ['source', 'gaps'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_RECORD_UNAVAILABLE', 'IFIND_SAVED_SECURITY_QUERY_INVALID'],
    title: '部分原证券查询记录无法核对',
    impact: '原记录不可读、内容损坏或身份不一致，不能将其作为可用候选；其他健康记录仍按各自结果判断。',
    next: '保留原记录，在数据源设置中查看不可用原因；请维护者核对原双响应与账户绑定，不能用手填名称或验证标记替代。', links: ['source', 'gaps'],
  },
  {
    codes: ['IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED', 'IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED'],
    title: '原证券查询发现范围未全部检查',
    impact: '本次有界发现仍有目录项未检查，可能因为已取得候选而提前结束；不能据此认定结果最新、历史不存在或范围完整。',
    next: '结合逐证券结果和原保存记录查看；不要把截断说明当作重新发送行情请求的指令。', links: ['source'],
  },
  {
    codes: ['IFIND_BJ_SELECTION_DISCOVERY_BOUNDED'],
    title: '北交所查询线索来自有界历史候选',
    impact: '候选仅提供原查询名称，不代表最新记录或当前证券核验已完成；实际采集仍须本次服务器重新检索并精确核对证券。',
    next: '以本批实际采集、保存引用及逐证券缺口为准。历史候选和采集成功均不授予模型输入、成交或执行用途。', links: ['source', 'research'],
  },
  {
    codes: ['ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED'],
    title: '采集许可校验尚未配置',
    impact: '当前宿主未接入来源采集许可校验，本次来源请求不能开始。',
    next: '查看当前来源设置，并请维护者接入可核验的采集许可。保存设置或等待重试不能补齐这项宿主配置。', links: ['source', 'gaps'],
  },
  {
    codes: ['ANALYSIS_SOURCE_ENTITLEMENT_NOT_READY', 'ANALYSIS_SOURCE_ENTITLEMENT_CHANGED', 'DATA_AUTHORIZATION_UNAVAILABLE'],
    title: '本次来源采集许可未确认',
    impact: '本次来源或请求的采集权利未通过校验，受影响来源不能继续取数。',
    next: '核对来源选择，由来源权利方与维护者确认当前许可及绑定；连接成功不能替代采集许可。', links: ['source', 'gaps'],
  },
  {
    codes: ['SOURCE_REFRESH_OWNER_UNAVAILABLE', 'ANALYSIS_SOURCE_RUNTIME_BINDING_REQUIRED', 'ANALYSIS_SOURCE_PROVIDER_UNAVAILABLE'],
    title: '来源运行绑定未就绪',
    impact: '当前账户缺少可用的来源或运行绑定，本次刷新不能继续。',
    next: '先查看账户的数据源设置；宿主绑定缺失需维护者处理，页面没有补建该绑定的授权开关。', links: ['source', 'gaps'],
  },
  {
    codes: ['PAPER_RESEARCH_OBSERVATION_BINDING_INVALID'],
    title: '研究运行绑定未就绪',
    impact: '当前研究所需的账户、模型或记录服务绑定未通过校验，不能仅据此判断数据源故障。',
    next: '查看资源缺口与模型设置，请维护者核对原研究运行绑定。', links: ['gaps', 'model'],
  },
  {
    codes: ['SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED'],
    title: '模型输入用途校验尚未登记',
    impact: '相关数据即使已保存，其字段仍不能送入当前模型；其他已获准材料可单独用于有限分析。',
    next: '请维护者与来源权利方登记可核验的逐字段模型输入用途许可。数据源设置不能授予该许可。', links: ['source', 'snapshots'],
  },
  {
    codes: ['SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED', 'SNAPSHOT_MODEL_INPUT_RIGHTS_EVIDENCE_UNAVAILABLE', 'MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED', 'FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED', 'MODEL_INPUT_RIGHTS_UNVERIFIED', 'USE_NOT_ALLOWED', 'NEWER_SNAPSHOT_INPUT_NOT_AUTHORIZED'],
    title: '部分材料未获模型输入用途许可',
    impact: '受影响证券、领域或字段不能用于本轮模型输入；实际采用的其他材料以下方来源记录为准。',
    next: '查看逐字段限制，由来源权利方与维护者核实本地或远程模型用途。采集成功和本地保存都不能替代用途许可。', links: ['source', 'snapshots'],
  },
  {
    codes: ['MODEL_NOT_CONFIGURED', 'MODEL_PROVIDER_NOT_CONFIGURED', 'MODEL_SETTINGS_UNAVAILABLE', 'PAPER_MODEL_SETTINGS_NOT_READY', 'PAPER_MODEL_CREDENTIAL_NOT_READY', 'PAPER_MODEL_CONNECTION_NOT_READY', 'PAPER_MODEL_ROUTE_NOT_READY', 'PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY', 'PAPER_MODEL_CREDENTIAL_BINDING_CHANGED', 'PAPER_MODEL_CREDENTIAL_BINDING_REVOKED', 'PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH', 'TEAM_FACTORY_ROUTE_CAPABILITY_INVALID', 'REMOTE_AUTH_FAILED'],
    title: '模型配置或凭据绑定不可用',
    impact: '对应角色无法使用当前模型配置，该角色及后续角色可能未完成。',
    next: '核对模型服务地址、模型名称、凭据和五角色主备模型；绑定仍不匹配时请维护者处理。', links: ['model', 'roles'],
  },
  {
    codes: ['PAPER_RESEARCH_OBSERVATION_MODEL_NOT_READY', 'PAPER_ANALYSIS_ONLY_CONTEXT_NOT_READY', 'MODEL_CAPABILITY_NOT_READY', 'PAPER_LOCAL_MODEL_NOT_READY', 'PAPER_MODEL_INFERENCE_NOT_READY'],
    title: '有限分析的模型运行条件未就绪',
    impact: '当前模型能力、账户绑定或调用校验尚未通过；仅凭这条原因无法确定是哪一项配置缺失。',
    next: '核对资源缺口、模型和角色设置；已配置仍未通过时请维护者查看原绑定与调用原因。', links: ['gaps', 'model', 'roles'],
  },
  {
    codes: ['HTTP_ERROR', 'PROVIDER_REQUEST_REJECTED', 'RESPONSE_INVALID', 'LIMITED_ANALYSIS_OUTPUT_INVALID', 'REMOTE_HTTP_ERROR'],
    title: '模型调用或返回内容失败',
    impact: '本次调用未取得合格结果；已完成角色的记录仍保留，不能据此认为五角色均已完成。',
    next: '核对服务状态与对应角色模型配置，再查看原调度安排和实际角色结果。', links: ['model', 'roles'],
  },
  {
    codes: ['PROVIDER_RATE_LIMITED', 'REMOTE_RATE_LIMITED'],
    title: '模型服务限流',
    impact: '当前模型服务暂不接受本次请求，相关角色结果尚未完成。',
    next: '查看服务与用量状态，等待原调度安排；不要连续提交相同请求。', links: ['model', 'usage'],
  },
  {
    codes: ['TIMEOUT', 'RESULT_UNKNOWN'],
    title: '请求结果尚未确认',
    impact: '本次请求可能已经发出，当前记录无法确认结果；费用也不能按零计算。',
    next: '先核对服务与用量记录，再查看原调度安排，避免立即重复发送。', links: ['usage', 'research'],
  },
  {
    codes: ['CLOCK_NOT_TRUSTED', 'CLOCK_UNCERTAINTY_EXCEEDED', 'TRUSTED_CLOCK_NOT_READY', 'PAPER_TRUSTED_CLOCK_STALE', 'PAPER_TRUSTED_CLOCK_REFRESHING', 'PAPER_TRUSTED_CLOCK_REALIGNING', 'ANALYSIS_SOURCE_CLOCK_REGRESSION', 'ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED'],
    title: '可信时间尚未就绪',
    impact: '当前不能确认请求时间或知识截止时点，受影响请求不能继续。',
    next: '查看资源状态，检查系统时间服务和网络，等待原时钟校准；当前可信时间绑定由服务器管理，页面不能强制设为可信。', links: ['gaps'],
  },
  {
    codes: ['GRANT_REVOKED', 'GRANT_NOT_FOUND', 'BUDGET_POLICY_STALE', 'PAPER_DATA_USAGE_POLICY_NOT_READY', 'PAPER_MODEL_GRANT_NOT_READY', 'PAPER_RESEARCH_OBSERVATION_MODEL_GRANT_NOT_READY', 'PAPER_MODEL_BUDGET_UNAVAILABLE'],
    title: '用量授权或政策未就绪', budget: true,
    impact: '当前请求的用量授权缺失、已撤销或政策已改变，不能继续发送；这不等于余额不足。',
    next: '查看当前账户用量状态，由原授权管理方核实授权和政策；该页面仅展示状态，不能续额或授予来源权利。', links: ['usage'],
  },
  {
    codes: ['BUDGET_EXHAUSTED', 'CALL_LIMIT_EXHAUSTED', 'REQUEST_COST_LIMIT'],
    title: '本次请求达到用量限制', budget: true,
    impact: '当前调用次数或费用限制阻止本次请求，已有结果不会因此变成完整研究。',
    next: '核对用量状态及原授权限制；页面没有充值或解除限制入口。', links: ['usage'],
  },
  {
    codes: ['INPUT_BYTES_LIMIT', 'OUTPUT_TOKEN_LIMIT', 'REQUEST_TIMEOUT_BUDGET_EXHAUSTED', 'SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND'],
    title: '请求容量或时间额度不足', budget: true,
    impact: '当前输入大小、输出上限或请求时间超过允许范围，不表示账户余额不足。',
    next: '查看原始限制和用量状态，请维护者核对该请求的容量或时间配置。', links: ['usage'],
  },
  {
    codes: ['SOURCE_REFRESH_PLAN_NOT_ACTIVE', 'PAPER_RESEARCH_PLAN_NOT_ACTIVE'],
    title: '当前计划未运行',
    impact: '来源刷新或有限分析暂不继续；已发送请求的结果仍按实际记录保留。',
    next: '查看账户原运行控制和研究状态；恢复须满足原有条件，不能靠刷新页面解除暂停或停止。', links: ['research'],
  },
  {
    codes: ['PAPER_APPLICATION_CLOSED'],
    title: '账户运行已关闭',
    impact: '本次运行不再发送新的来源或模型请求。',
    next: '从原账户入口重新打开账户，并查看研究状态及资源缺口。', links: ['research', 'gaps'],
  },
  {
    codes: ['PAPER_EMERGENCY_STOP_ACTIVE'],
    title: '紧急停止仍生效',
    impact: '当前请求被紧急停止阻止，自动重试不会解除该状态。',
    next: '在原账户运行控制中核对紧急停止；只能由用户本人按原流程解除。', links: ['research'],
  },
  {
    codes: ['AUTO_RESEARCH_SUPERSEDED', 'SOURCE_REFRESH_CONTEXT_CHANGED'],
    title: '本轮运行范围或配置已改变',
    impact: '旧轮次不能继续使用原账户、配置或来源上下文；这不一定是用户暂停。',
    next: '查看当前账户研究状态，等待当前范围的原调度重新检查。', links: ['research'],
  },
  {
    codes: ['LIMITED_ANALYSIS_WAITING', 'ANALYSIS_SOURCE_REFRESH_BUSY', 'INTERVENTION_PENDING'],
    title: '等待原调度或运行切换',
    impact: '尚未到运行时点、已有请求进行中，或运行操作正在切换；本条原因本身不表示许可已具备。',
    next: '查看本页的下次安排和其他缺口，等待当前操作结束。', links: ['research'],
  },
  {
    codes: ['FREE_DATA_UPSTREAM_UNAVAILABLE', 'FREE_DATA_OPERATION_TIMEOUT', 'FREE_DATA_EMPTY', 'FINANCIAL_UPSTREAM_UNAVAILABLE', 'FINANCIAL_HTTP_STATUS'],
    title: '本次来源请求未取得可用内容',
    impact: '受影响行情或财务输入尚未更新；已有快照仍需分别校验时间与用途许可。',
    next: '检查网络和来源设置，再查看原调度的后续安排。', links: ['source', 'snapshots'],
  },
  {
    codes: ['FREE_DATA_WORKER_IPC_INVALID', 'FREE_DATA_WORKER_REAP_FAILED'],
    title: '来源工作进程异常',
    impact: '本次来源工作进程未正常返回或退出，不能确认本次采集完成。',
    next: '保留技术详情并请维护者检查工作进程；该原因不能仅归为供应商网络故障。', links: ['gaps'],
  },
  {
    codes: ['SAVED_SNAPSHOT_NOT_PROVIDED', 'MARKET_RAW_DATA_NOT_PRESENT_AT_CUTOFF', 'FINANCIAL_DATA_NOT_PRESENT_AT_CUTOFF', 'NOT_PROVIDED_FOR_ANALYSIS', 'MARKET_AND_FINANCIAL_INPUT_NOT_PROVIDED', 'MARKET:NOT_PROVIDED', 'FINANCIAL:NOT_PROVIDED', 'MARKET:NOT_QUALIFIED', 'FINANCIAL:NOT_QUALIFIED'],
    title: '本轮缺少可用分析材料',
    impact: '当前记录没有提供相关领域的合格输入，不能据此判断上游是否有数据。',
    next: '查看本地快照、采集状态和逐证券来源限制；已有文件仍须核验原时间与用途许可。', links: ['snapshots', 'source'],
  },
  {
    codes: ['FUTURE_DATA_EXCLUDED', 'SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF', 'FIELD_AFTER_CUTOFF', 'SAVED_SNAPSHOT_CUTOFF_UNVERIFIED', 'SNAPSHOT_ORIGINAL_CUTOFF_UNVERIFIED'],
    title: '部分证据不满足本轮时间要求',
    impact: '证据晚于知识截止，或原截止时间无法核实；相关字段未被采用。',
    next: '查看快照原时间和逐字段状态。较新数据只能由后续轮次按其知识截止重新判断，不能改写本轮时间。', links: ['snapshots'],
  },
  {
    codes: ['SNAPSHOT_CANDIDATES_NOT_EXAMINED', 'PARTIAL_FIELD_COVERAGE', 'PARTIAL_SOURCE_SCOPE'],
    title: '本批材料覆盖不完整',
    impact: '本批尚未形成完整的证券、候选快照或字段覆盖；缺失与未检查的具体范围以下方明细为准。',
    next: '查看本批范围和逐字段输入状态，再查看后续安排。', links: ['research', 'snapshots'],
  },
  {
    codes: ['LIMITED_ANALYSIS_ONLY', 'NO_TRADING_OR_HOLD_QUALIFICATION', 'NOT_FULL_RESEARCH', 'NOT_EXECUTION_QUALIFIED'],
    title: '本轮仅具备有限分析范围',
    impact: '已取得的结果仍不能作为完整研究、交易或 HOLD 观望结论。',
    next: '查看实际角色结果及来源缺口；后续研究仍须经过原资格检查。', links: ['research'],
  },
  {
    codes: ['FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT'],
    title: '上轮结束结果未确认',
    impact: '恢复记录不能证明上轮请求或角色已完成。',
    next: '查看原记录与下次安排，保留未知结果，不把中断视为成功或零费用。', links: ['research'],
  },
];
const FOLLOWUP_CAUSE_BY_CODE = new Map(FOLLOWUP_CAUSES.flatMap(cause => cause.codes.map(code => [code, cause])));

function followupReasonGuidance(value, context) {
  const raw = item => esc(item == null ? '记录未提供' : typeof item === 'string' ? item : JSON.stringify(item));
  const fields = ['reason_code', 'error_code'];
  const values = fields.map(key => value[key]).filter(item => item != null && item !== '');
  if (Array.isArray(value.limitations)) values.push(...value.limitations);
  if (context === 'source' && Array.isArray(value.missing)) {
    for (const item of value.missing.slice(0,8).filter(record)) if (typeof item.code === 'string') values.push(item.code);
  }
  // Execution qualification can remain NOT_READY after successful observation.
  // Only actual run/source limitations belong in the request-cause explanation.
  const entries = record(value.source_summary)?.entries;
  if (Array.isArray(entries)) {
    for (const entry of entries.slice(0, 32).filter(record)) {
      if (Array.isArray(entry.limitations)) values.push(...entry.limitations.slice(0, 32));
      if (!Array.isArray(entry.field_status)) continue;
      for (const field of entry.field_status.slice(0, 64).filter(record)) {
        if (Array.isArray(field.limitations)) values.push(...field.limitations.slice(0, 16));
      }
    }
  }
  const causes = new Set();
  const listingGuidance = new Set();
  const dailySourceGuidanceTexts = new Map();
  let unknown = false;
  for (const code of values) {
    const cause = typeof code === 'string' ? FOLLOWUP_CAUSE_BY_CODE.get(code) : null;
    if (cause) causes.add(cause);
    else {
      const listing = dailyListingGuidance(code);
      const dailySource = dailySourceGuidance(code);
      if (listing) listingGuidance.add(listing);
      else if (dailySource) {
        const entry = dailySourceGuidanceTexts.get(dailySource) || { statuses: new Set(), codes: new Set() };
        entry.statuses.add(typeof value.status === 'string' ? value.status : 'UNKNOWN');
        if (typeof code === 'string') entry.codes.add(code);
        dailySourceGuidanceTexts.set(dailySource, entry);
      }
      else unknown = true;
    }
  }
  const cards = [...causes].map(cause => {
    const usage = cause.budget ? context === 'source' || values.includes('PAPER_DATA_USAGE_POLICY_NOT_READY')
      ? '本次来源采集使用 DATA 数据用量；数据用量授权不授予来源采集或模型输入权利。'
      : '本次模型请求使用 MODEL 模型用量；模型用量授权不授予材料的模型输入权利。' : '';
    return `<article class="research-reason-guidance"><h4>${esc(cause.title)}</h4>
      <p>影响：${esc(cause.impact)}${esc(usage)}</p><p>下一步：${esc(cause.next)}</p>
      <p>${cause.links.map(key => { const [href, label] = FOLLOWUP_LINKS[key]; return `<a href="${href}">${label}</a>`; }).join(' · ')}</p></article>`;
  }).join('');
  const listingCards = [...listingGuidance].map(guidance => `<article class="research-reason-guidance"><h4>上市日期资料待处理</h4>
    <p>${esc(guidance)}</p><a href="${FOLLOWUP_LINKS.gaps[0]}">${FOLLOWUP_LINKS.gaps[1]}</a></article>`).join('');
  const dailySourceCards = [...dailySourceGuidanceTexts.entries()].map(([guidance, entry]) => {
    const statusLabels = {
      WAITING: '等待中', RUNNING: '处理中，尚未确认结果', BACKOFF: '本轮未完成，已进入退避',
      FAILED: '本轮失败', BLOCKED: '本轮被阻断', NOT_READY: '条件尚未就绪', UNAVAILABLE: '状态不可用',
    };
    const statuses = [...entry.statuses];
    const statusText = statuses.length
      ? statuses.map(status => statusLabels[status] || (status === 'UNKNOWN' ? '未知（记录未提供）' : `未知状态（${esc(status)}）`)).join('；')
      : '未知（记录未提供）';
    return `<article class="research-reason-guidance"><h4>日线来源状态待确认</h4>
      <p class="field-hint">账户日线状态：${statusText}</p>
      <p>影响：${esc(guidance)}</p>
      <p>下一步：查看数据源设置、账户范围版本或资源缺口，按具体原因核对。</p>
      <p><a href="${FOLLOWUP_LINKS.source[0]}">${FOLLOWUP_LINKS.source[1]}</a> · <a href="${FOLLOWUP_LINKS.gaps[0]}">${FOLLOWUP_LINKS.gaps[1]}</a></p></article>`;
  }).join('');
  const dailyTechnicalDetails = dailySourceGuidanceTexts.size
    ? `<p>日线状态码：${raw(value.status)}</p><p>日线原因码：${[...new Set(
      [...dailySourceGuidanceTexts.values()].flatMap(entry => [...entry.codes]),
    )].map(code => esc(code)).join('、') || '记录未提供'}</p>`
    : '';
  const missing = !values.length && ['NOT_READY', 'BACKOFF', 'FAILED'].includes(value.status);
  const unknownNotice = unknown || missing ? `<article class="research-reason-guidance"><h4>${unknown ? '存在尚未识别的原因' : '记录未提供失败原因'}</h4>
    <p>影响：当前记录不足以确定具体影响，不能据此认定权限、模型或预算已就绪。</p>
    <p>下一步：展开技术详情并查看资源状态；请维护者核对原记录，不能保证等待重试即可解决。</p>
    <a href="${FOLLOWUP_LINKS.gaps[0]}">${FOLLOWUP_LINKS.gaps[1]}</a></article>` : '';
  const qualificationNotice = Array.isArray(value.qualification_reasons) && value.qualification_reasons.length
    ? `<article class="research-reason-guidance"><h4>完整研究或执行资格仍有缺口</h4>
      <p>影响：这些资格记录不代表本轮采集或有限分析失败，也不能据此确认完整研究或执行已就绪。</p>
      <p>下一步：查看技术详情中的资格原因及<a href="${FOLLOWUP_LINKS.gaps[0]}">资源缺口</a>，本轮实际结果以运行和角色记录为准。</p></article>` : '';
  return `${cards}${listingCards}${dailySourceCards}${unknownNotice}${qualificationNotice}<details><summary>原因与限制的技术详情</summary>
    <p>reason_code：${raw(value.reason_code)}</p><p>error_code：${raw(value.error_code)}</p>
    ${dailyTechnicalDetails}<p>limitations：${textList(value.limitations)}</p><p>qualification_reasons：${textList(value.qualification_reasons)}</p></details>`;
}

function followupScheduleGuidance(value) {
  const guidance = {
    BACKOFF: '本轮未完成，已进入退避。下次时间是重新检查的安排，不保证能够采集；许可、配置或预算缺口仍须先解决。',
    WAITING: '等待原调度到达下次安排；是否可以发送请求仍以届时的许可、时间和用量校验为准。',
    RUNNING: '本轮正在进行，尚未确认结果；请等待状态更新。',
    PAUSED: '当前跟踪已暂停。请查看原账户运行控制与恢复条件；刷新页面不会解除暂停。',
  };
  return Object.hasOwn(guidance, value.status) ? `<p class="field-hint">${guidance[value.status]}</p>` : '';
}

function finiteAnalysisNotice(outcome) {
  const orders = Number.isSafeInteger(outcome?.orders_created) && outcome.orders_created >= 0
    ? `${outcome.orders_created} 笔` : '未知（记录未提供）';
  return `<div class="lock-hint">本轮仅为有限分析，不能作为完整研究、交易决定或 HOLD 观望结论。</div>
    <div class="field-hint">有限分析编号：${esc(outcome?.limited_run_id || '未提供')} · 新建订单：${orders}。</div>
    <div class="field-hint">局限与缺失：${textList(outcome?.limitations)}</div>`;
}

function followupScope(scope, label = '新闻检查范围') {
  if (!record(scope)) return `<p class="field-hint">本批${esc(label)}未知（记录未提供）。</p>`;
  const selected = Array.isArray(scope.selected_symbols) ? scope.selected_symbols : null;
  const unscanned = Array.isArray(scope.not_scanned_this_batch) ? scope.not_scanned_this_batch : null;
  const unscannedCount = unscanned ? unscanned.length
    : Number.isSafeInteger(scope.not_scanned_this_batch) && scope.not_scanned_this_batch >= 0 ? scope.not_scanned_this_batch : '未知';
  const total = Number.isSafeInteger(scope.total_symbols) && scope.total_symbols >= 0 ? scope.total_symbols : '未知';
  return `<p class="field-hint">${esc(label)}：本批 ${selected ? selected.length : '未知'} 只 / 总计 ${total} 只；本批未检查 ${unscannedCount} 只。</p>
    <details><summary>查看本批范围</summary><p>本批标的：${textList(selected)}</p><p>本批未检查标的：${textList(unscanned, '记录仅提供数量，未提供名单')}</p></details>`;
}

function limitedAnalysisLimitations(values) {
  const labels = {
    NOT_PROVIDED_FOR_ANALYSIS: '本次未提供获准的分析输入；不代表来源确认无数据',
    MARKET_AND_FINANCIAL_INPUT_NOT_PROVIDED: '本次未提供获准的行情与财务分析输入；不代表来源确认无数据',
    'MARKET:NOT_PROVIDED': '行情：本次未提供获准的分析输入；不代表来源确认无数据',
    'FINANCIAL:NOT_PROVIDED': '财务：本次未提供获准的分析输入；不代表来源确认无数据',
    LIMITED_ANALYSIS_ONLY: '仅可用于有限分析',
    NO_TRADING_OR_HOLD_QUALIFICATION: '不具备交易或 HOLD 判断资格',
    NOT_FULL_RESEARCH: '本次不具备完整研究证据',
    NOT_EXECUTION_QUALIFIED: '本次分析不具备执行资格',
  };
  return textList(Array.isArray(values) ? values.map(value => Object.hasOwn(labels, value) ? `${labels[value]}（${value}）` : value) : values);
}

function archivedFollowup(value) {
  return value.restored_from_checkpoint === true && value.details_in_archive === true;
}

function followupCheckpointNotice(value) {
  const archived = archivedFollowup(value)
    ? '<p class="field-hint">已恢复最近跟踪记录与下次安排；完整分析见研究档案。</p>' : '';
  const interrupted = value.status === 'INTERRUPTED'
    || value.reason_code === 'FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT'
    ? '<p class="lock-hint">上轮跟踪中断，未确认完成；下次安排仍可查看。</p>' : '';
  return archived + interrupted;
}

function limitedSourceStateText(status, authorized) {
  if (status === 'AVAILABLE') return authorized === true
    ? '本轮已提供获准证据' : '可用状态与授权不一致，未确认获准';
  return ({NOT_PROVIDED:'本轮未提供输入',NOT_QUALIFIED:'未通过本轮输入资格',UNAVAILABLE:'本轮来源不可用'})[status]
    || `输入状态未知（${status || '未提供'}）`;
}

function limitedSourceLimitations(values) {
  const labels = {
    MARKET_MODEL_INPUT_RIGHTS_UNVERIFIED:'行情证据的 MODEL_INPUT 用途许可未核实',
    FINANCIAL_MODEL_INPUT_RIGHTS_UNVERIFIED:'财务证据的 MODEL_INPUT 用途许可未核实',
    MODEL_INPUT_RIGHTS_UNVERIFIED:'MODEL_INPUT 用途许可未核实',
    FUTURE_DATA_EXCLUDED:'证据晚于本轮知识截止时点，已排除',
    SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND:'来源超出本轮输入上限，未送入模型',
    SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED:'快照来源尚未完成模型输入许可登记',
    SNAPSHOT_MODEL_INPUT_FIELD_AFTER_CUTOFF:'字段证据晚于知识截止时点，未采用',
    SNAPSHOT_MODEL_INPUT_USE_NOT_ALLOWED:'此用途未获准，不能作为本轮模型输入',
    SNAPSHOT_ORIGINAL_CUTOFF_UNVERIFIED:'已保存快照的原知识截止时点尚未核实',
    SAVED_SNAPSHOT_CUTOFF_UNVERIFIED:'已保存快照的原知识截止时点尚未核实',
    SAVED_SNAPSHOT_NOT_PROVIDED:'本轮没有已提供且可核验的快照引用',
    SNAPSHOT_CANDIDATES_NOT_EXAMINED:'本批只检查了有限数量的快照候选',
    PARTIAL_FIELD_COVERAGE:'仅部分字段可作为本轮输入',
    NEWER_SNAPSHOT_INPUT_NOT_AUTHORIZED:'较新的快照输入未获准，本轮采用较旧的获准证据',
    FIELD_AFTER_CUTOFF:'字段证据晚于知识截止时点，未采用',
    USE_NOT_ALLOWED:'此用途未获准，不能作为本轮模型输入',
    NOT_PROVIDED_FOR_ANALYSIS:'本轮未提供获准分析输入；不代表来源确认无数据',
  };
  return textList(Array.isArray(values) ? values.map(value => Object.hasOwn(labels,value) ? `${labels[value]}（${value}）` : value) : values);
}

function minuteObservationLink(row, accountId) {
  if (typeof accountId !== 'string' || !/^paper-account-[a-f0-9]{32}$/.test(accountId)
      || typeof row.instrument_id !== 'string' || !/^CN\.(SH|SZ|BJ)\.\d{6}$/.test(row.instrument_id)
      || typeof row.observation_id !== 'string' || !/^mrd_[a-f0-9]{32}$/.test(row.observation_id)
      || typeof row.content_digest !== 'string' || !/^[a-f0-9]{64}$/.test(row.content_digest)) return '';
  const [,market,code]=row.instrument_id.split('.');
  const reference={version:1,account_id:accountId,symbol:`${code}.${market}`,
    observation_id:row.observation_id,content_digest:row.content_digest};
  const href='/settings.html#ifind-observation='+encodeURIComponent(JSON.stringify(reference));
  return `<p><a class="btn btn-sm" href="${esc(href)}" referrerpolicy="no-referrer">定位原分钟观察（手动只读）</a></p>`;
}

function minuteSourceEvidence(row, accountId) {
  const raw = value => typeof value === 'string' && value ? esc(value) : '未提供';
  const observation = typeof row.observation_id === 'string' && /^mrd_[a-f0-9]{32}$/.test(row.observation_id) ? esc(row.observation_id) : '未提供可核对编号';
  const digest = typeof row.content_digest === 'string' && /^[a-f0-9]{64}$/.test(row.content_digest) ? esc(row.content_digest) : '未提供可核对摘要';
  const bounded = row.discovery_scope === 'BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY';
  const truncation = row.discovery_truncated === true ? '本次发现已截断，存在未显示或未检查范围。'
    : row.discovery_truncated === false ? '本次发现未报告截断；仍不证明完整历史或最新记录。'
      : '发现是否截断：未知（原记录未提供明确布尔状态）。';
  return `<p>领域：MINUTE_MARKET；频率：${row.period === '1m' ? '1m（分钟）' : `未确认（原值：${raw(row.period)}）`}。</p>
    <p>原分钟观察编号：${observation}</p><p>原观察内容摘要：${digest}</p>${minuteObservationLink(row,accountId)}
    <p>原采集请求窗口：${raw(row.requested_start)} 至 ${raw(row.requested_end)}。</p>
    <p>本次发现窗口：${raw(row.discovery_start)} 至 ${raw(row.discovery_end)}。</p>
    <p>发现范围：${bounded ? '原本地目录的有界候选，不是完整历史。' : `未确认（原值：${raw(row.discovery_scope)}）。`}${esc(truncation)}</p>
    <p>原本机取得时间：${raw(row.observed_at)}；可知时间（原校验提供时）：${raw(row.available_at)}。</p>
    <p class="field-hint">编号、摘要、原窗口及发现状态仅说明本轮来源引用；本机取得时间不证明供应商可知时点。不能据此确认模型输入许可、成交或交易权限，实际输入状态与逐字段限制仍按本轮原校验结果显示；没有观察编号也不代表本地不存在其他记录。</p>`;
}

function limitedAnalysisSources(limited, accountId) {
  const summary = record(limited.source_summary);
  if (!summary) return '<p class="field-hint">本条记录未提供逐证券输入来源摘要，不能据此确认行情或财务已送入模型。</p>';
  const entries = Array.isArray(summary.entries) ? summary.entries.filter(record) : [];
  const kinds = {ACCOUNT_SUMMARY:'账户摘要',MARKET:'行情',FINANCIAL:'财务',NEWS_ANNOUNCEMENT:'新闻公告'};
  const timestamp = value => typeof value === 'string' && value ? esc(when(value)) : '未提供';
  return `<div class="limited-analysis-sources"><h4>本轮实际分析输入来源</h4>
    <p class="field-hint">知识截止时点：${timestamp(summary.knowledge_cutoff)}。以下仅说明本轮输入资格，不代表完整研究资格或交易权限。来源缺失、未获用途许可和未来证据分别显示；时间资格以来源校验结果为准。</p>
    <div class="table-wrap"><table class="data-table"><thead><tr><th>证券与领域</th><th>本轮输入状态</th><th>来源与证据</th><th>限制及字段状态</th></tr></thead><tbody>${entries.length ? entries.map(row => {
      const authorized = row.status === 'AVAILABLE' && row.model_input_authorized === true;
      const minute = row.kind === 'MARKET' && row.domain === 'MINUTE_MARKET';
      const fields = Array.isArray(row.field_status) ? row.field_status.filter(record) : [];
      return `<tr><td>${esc(row.instrument_id || (row.kind === 'ACCOUNT_SUMMARY' ? '账户范围' : '证券未提供'))}<div>${esc(minute ? '分钟行情原始观察' : kinds[row.kind] || row.kind || '领域未提供')}</div></td>
        <td>${esc(limitedSourceStateText(row.status,row.model_input_authorized))}</td>
        <td>${esc(row.provider_id || '来源标识未提供')}<details><summary>证据与时间</summary>
          <p>引用：${esc(row.evidence_ref || '未提供')}</p>
          ${minute ? minuteSourceEvidence(row, !limited.error_code && !row.error_code && limited.status==='LIMITED_ANALYSIS' && limited.state==='COMPLETED' && limited.analysis_context_status==='SNAPSHOT_BOUND' && row.status==='AVAILABLE' && row.model_input_authorized===true && row.provider_id==='IFIND' && row.period==='1m' ? accountId : null) : `${row.snapshot_id ? `<p>快照：${esc(row.snapshot_id)}</p>` : ''}
          ${row.snapshot_content_hash ? `<p>快照内容摘要：${esc(row.snapshot_content_hash)}</p>` : ''}
          <p>观察时间：${timestamp(row.observed_at)}；可知时间：${timestamp(row.available_at)}。</p>`}</details></td>
        <td>输入限制：${limitedSourceLimitations(row.limitations)}
          ${fields.length ? `<details><summary>逐字段输入状态</summary><ul>${fields.map(field => `<li>${esc(field.field || '字段未提供')}：${esc(limitedSourceStateText(field.status,authorized))}；${limitedSourceLimitations(field.limitations)}</li>`).join('')}</ul></details>` : ''}</td></tr>`;
    }).join('') : '<tr><td colspan="4">本轮未提供输入来源明细，不能据此确认任一领域的数据可用于模型。</td></tr>'}</tbody></table></div></div>`;
}

function limitedAnalysisRoles(limited) {
  const labels = new Map([
    ['market_analyst','行情分析'],['fundamental_analyst','基本面分析'],
    ['news_announcement_analyst','新闻公告分析'],['counter_reviewer','反证审查'],['synthesizer','组合分析汇总'],
  ]);
  const contextLabels = {
    SNAPSHOT_BOUND: '原快照绑定记录；不代表当前行情或交易资格。',
    HISTORICAL_PARTIAL: '仅展示此前已完成角色的历史部分记录，不是当前完整分析。',
    VALIDATION_FAILED: '本轮账户、配置或来源上下文复核失败；全部正文不作为当前结果展示。',
    UNVERIFIED: '旧记录的上下文无法确认；正文暂不展示，原始记录保留供审计。',
  };
  const contextStatus = Object.prototype.hasOwnProperty.call(contextLabels, limited.analysis_context_status)
    ? limited.analysis_context_status : 'UNVERIFIED';
  const contextVisible = ['SNAPSHOT_BOUND', 'HISTORICAL_PARTIAL'].includes(contextStatus);
  const rawRoles = Array.isArray(limited.role_views) ? limited.role_views : limited.roles;
  const roles = Array.isArray(rawRoles) ? rawRoles.filter(record) : null;
  const roleLabel = id => labels.get(id) || id || '角色未提供';
  const phase = limited.status === 'INTERRUPTED' ? '上轮角色流程中断，未确认完成'
    : limited.state === 'PARTIAL' ? '本批角色流程未全部完成'
    : limited.state === 'COMPLETED' ? '本批角色流程结束，结果仍为有限分析' : '角色流程状态未提供';
  return `<div class="limited-analysis-roles"><p class="field-hint">${contextLabels[contextStatus]}</p><p class="field-hint">${phase} · 已返回角色记录 ${roles ? new Set(roles.map(row => row.role_id)).size : '未知'} / 5。</p>
    <p class="field-hint">未执行角色：${textList(Array.isArray(limited.unexecuted_roles) ? limited.unexecuted_roles.map(roleLabel) : null)}</p>
    ${roles?.length ? roles.map(row => {
      const analysis = contextVisible && row.status === 'LIMITED_ANALYSIS' && !row.error_code
        ? record(row.analysis) : null;
      const status = row.status === 'LIMITED_ANALYSIS' ? '已取得有限分析' : row.status === 'FAILED' ? '角色失败' : row.status || '状态未提供';
      return `<article class="limited-analysis-role"><h4>${esc(roleLabel(row.role_id))} · ${esc(status)}</h4>
        <p class="field-hint">记录 ${esc(row.record_id || '未提供')}。</p>
        ${row.error_code ? followupReasonGuidance({error_code: row.error_code}, 'analysis') : ''}
        ${analysis ? `<p>${esc(analysis.summary || '未提供分析摘要')}</p><details><summary>观察、疑点与来源</summary>
          <p>观察：${textList(analysis.observations)}</p><p>疑点与反证：${textList(analysis.concerns)}</p>
          <p>来源引用：${textList(analysis.evidence_refs)}</p><p>分析局限：${limitedAnalysisLimitations(analysis.limitations)}</p></details>`
          : !contextVisible ? '<p class="field-hint">本轮正文已隔离，原始记录仅供历史审计。</p>'
            : archivedFollowup(limited) ? '<p class="field-hint">该角色分析内容保存在研究档案。</p>'
            : '<p class="field-hint">该角色未返回可显示的分析内容。</p>'}</article>`;
    }).join('') : archivedFollowup(limited) ? '<p class="field-hint">此处仅恢复角色状态，完整分析请查看研究档案。</p>'
      : '<p class="field-hint">本条记录未提供角色输出，不能据此认为五个角色均已运行。</p>'}</div>`;
}

function limitedAnalysisMarkup(limited, accountId) {
  if (!limited) return '';
  const status = {LIMITED_ANALYSIS:'有限分析记录',NOT_READY:'有限分析未就绪',NOT_CHECKED:'尚未进行有限分析',INTERRUPTED:'上轮有限分析中断，未确认完成'};
  const advice = limited.analysis_context_status === 'SNAPSHOT_BOUND' && limited.state === 'COMPLETED'
    ? record(limited.next_research) : null;
  const delay = Number.isSafeInteger(advice?.next_research_delay_seconds) && advice.next_research_delay_seconds >= 0
    ? `${advice.next_research_delay_seconds} 秒` : '未知（记录未提供）';
  const safeBoundary = limited.trade_eligible === false && limited.hold_eligible === false;
  const orders = Number.isSafeInteger(limited.orders_created) && limited.orders_created >= 0
    ? `${limited.orders_created} 笔` : '未知（记录未提供）';
  return `<div class="research-limited-analysis"><h3>五角色有限分析</h3>
    <p>${esc(status[limited.status] || limited.status || '状态未知')} · 运行 ${esc(limited.run_id || '未提供')}。</p>
    ${followupCheckpointNotice(limited)}
    <p class="lock-hint">本流程仅允许五个角色对获准输入开展有限分析，不能作为完整策略决策、交易依据或 HOLD 观望结论。${safeBoundary ? '' : '无执行权状态未完整确认。'}新建订单：${orders}。</p>
    <p class="field-hint">下次有限分析：${limited.next_run_at ? esc(when(limited.next_run_at)) : '未知（记录未提供）'}。</p>
    ${advice ? `<p class="field-hint">团队建议间隔：${delay}；理由：${esc(advice.reason || '记录未提供')}。</p>` : ''}
    ${followupScheduleGuidance(limited)}
    ${followupReasonGuidance(limited, 'analysis')}
    <p class="field-hint">行情、财务若标记本轮未提供输入，表示当前未提供获准的分析输入，不能据此判断来源是否有数据。</p>
    ${followupScope(limited.research_scope, '有限分析范围')}
    ${limitedAnalysisSources(limited,accountId)}
    ${limitedAnalysisRoles(limited)}
  </div>`;
}

function minuteRefreshRecords(source, accountId) {
  const validInstrument=value=>typeof value==='string' && /^CN\.(SH|SZ|BJ)\.\d{6}$/.test(value);
  const validObservation=value=>record(value) && validInstrument(value.instrument_id)
    && typeof value.observation_id==='string' && /^mrd_[a-f0-9]{32}$/.test(value.observation_id)
    && typeof value.content_digest==='string' && /^[a-f0-9]{64}$/.test(value.content_digest);
  const observations=Array.isArray(source.observations)?source.observations:null;
  const confirmed=source.status==='SAVED' && observations && observations.length>=1 && observations.length<=8 && observations.every(validObservation)
    && new Set(observations.map(item=>item.instrument_id)).size===observations.length
    && new Set(observations.map(item=>item.observation_id)).size===observations.length;
  const reasons={IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED:'自动采集用途尚未获准',ANALYSIS_SOURCE_TRUSTED_CLOCK_REQUIRED:'缺少本次采集所需可信时间',
    IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED:'缺少北交所证券原检索问题绑定',SOURCE_REFRESH_RESULT_INVALID:'原保存记录或身份无法核对'};
  const missing=Array.isArray(source.missing)?source.missing:null;
  const stableCode=value=>typeof value==='string' && /^[A-Z][A-Z0-9_]{2,127}$/.test(value);
  const shown=observations?.slice(0,8) || [];
  const markup=`<div class="research-minute-refresh-records"><h4>本批同花顺分钟观察</h4>
    <p class="field-hint">以下仅引用原分钟存储记录，不是日线快照；原数值、量额单位与时间含义须分别核实，保存不授予模型或成交资格。</p>
    ${source.status==='SAVED' && !confirmed?'<p class="lock-hint">原状态报告 SAVED，但分钟观察身份列表不完整或不符合本批范围；保存身份仍待核对。</p>':''}
    ${source.status!=='SAVED' && shown.length?'<p class="lock-hint">当前状态没有确认已保存，原观察字段未作为保存回执展示。</p>':''}
    ${source.status==='SAVED' && shown.length?`<div class="table-wrap"><table class="data-table"><thead><tr><th>证券</th><th>原观察编号</th><th>原内容摘要</th></tr></thead><tbody>${shown.map(item=>validObservation(item)
      ?`<tr><td>${esc(item.instrument_id)}</td><td>${esc(item.observation_id)}</td><td>${esc(item.content_digest)}${confirmed && !source.error_code ? minuteObservationLink(item,accountId) : ''}</td></tr>`
      :'<tr><td colspan="3">此项原观察身份无法确认，未补造编号或摘要。</td></tr>').join('')}</tbody></table></div>`
      :'<p class="field-hint">本条记录未提供可展示的已保存观察引用，不能据此认定本地没有其他记录。</p>'}
    ${observations && observations.length>8?'<p class="lock-hint">返回观察数量超过本批约定，最多显示前 8 条；未据此确认完整范围。</p>':''}
    <h4>本批逐证券缺失与原因</h4>
    ${missing?.length?`<ul>${missing.slice(0,8).map(item=>record(item)?`<li>${validInstrument(item.instrument_id)?esc(item.instrument_id):'证券身份未知'}：${stableCode(item.code)?`${esc(reasons[item.code] || FOLLOWUP_CAUSE_BY_CODE.get(item.code)?.title || '原原因尚未分类，请核对诊断码')}（${esc(item.code)}）`:'原因未知（未提供稳定原因码）'}</li>`:'<li>缺失项格式无法确认。</li>').join('')}</ul>${missing.length>8?'<p class="lock-hint">缺失列表超出本批约定，仅显示前 8 条，其他范围未知。</p>':''}`
      :`<p class="field-hint">${missing?'原记录未报告本批逐证券缺失；不代表完整市场覆盖。':'原记录未提供逐证券缺失列表，不能按无缺失处理。'}</p>`}
  </div>`;
  return {confirmed,markup};
}

function sourceRefreshMarkup(source, accountId) {
  if (!source) return '';
  const labels = {
    NOT_CHECKED:'尚未采集来源',NOT_READY:'来源采集未就绪',WAITING:'等待下次采集',
    RUNNING:'正在采集来源',SAVED:'已报告保存，来源类型未确认',BACKOFF:'采集失败，等待重试',FAILED:'来源采集失败',
    INTERRUPTED:'上次采集中断，未确认完成',PAUSED:'来源采集已暂停',
  };
  const minute=source.source_kind==='IFIND_MINUTE_OBSERVATION';
  const daily=source.source_kind==='DAILY_MARKET_SNAPSHOT';
  const dailySaved=daily && typeof source.snapshot_id==='string' && Boolean(source.snapshot_id)
    && typeof source.snapshot_content_hash==='string' && /^[a-f0-9]{64}$/.test(source.snapshot_content_hash);
  const minuteRecords=minute?minuteRefreshRecords(source,accountId):null;
  const oldSnapshot=!source.source_kind && (typeof source.snapshot_id==='string' && Boolean(source.snapshot_id)
    || typeof source.snapshot_content_hash==='string' && Boolean(source.snapshot_content_hash));
  const status = source.status==='SAVED' && minute ? minuteRecords.confirmed ? '同花顺分钟观察已保存' : '同花顺分钟观察保存身份待核对（原状态 SAVED）'
    : source.status==='SAVED' && daily ? dailySaved ? '日线研究快照已保存' : '日线研究快照保存身份待核对（原状态 SAVED）'
    : source.status==='SAVED' && oldSnapshot ? '已保存本地快照' : Object.hasOwn(labels,source.status) ? labels[source.status] : source.status || '状态未知';
  const timestamp = value => typeof value === 'string' && value ? esc(when(value)) : '未知（记录未提供）';
  const orders = Number.isSafeInteger(source.orders_created) && source.orders_created >= 0
    ? `${source.orders_created} 笔` : '未知（记录未提供）';
  const hasSnapshotId = typeof source.snapshot_id === 'string' && Boolean(source.snapshot_id);
  const hasSnapshotHash = typeof source.snapshot_content_hash === 'string' && Boolean(source.snapshot_content_hash);
  return `<div class="research-source-refresh"><h3>本地来源刷新</h3>
    <p>${esc(status)}。</p>
    <p class="lock-hint">本地保存不代表已获准模型输入，也不代表完整研究、交易资格或 HOLD 观望结论。新建订单：${orders}。</p>
    ${source.restored_from_checkpoint === true ? '<p class="field-hint">已恢复上次采集记录与安排。</p>' : ''}
    <p class="field-hint">最近检查：${timestamp(source.checked_at)}；下次采集安排：${timestamp(source.next_run_at)}。</p>
    ${source.knowledge_cutoff ? `<p class="field-hint">本轮知识截止时点：${timestamp(source.knowledge_cutoff)}。</p>` : ''}
    ${daily ? `<p class="field-hint">记录中的行情所属日：${typeof source.market_input_day==='string' && /^\d{4}-\d{2}-\d{2}$/.test(source.market_input_day)?esc(source.market_input_day):'未知（记录未提供或格式待核对）'}；本次取数：${source.acquired===true?'重新采集':source.acquired===false?'复用已采集快照':'未知（记录未提供）'}。</p>` : ''}
    ${followupScheduleGuidance(source)}
    ${followupReasonGuidance(source, 'source')}
    ${Number.isSafeInteger(source.consecutive_failures) && source.consecutive_failures >= 0 ? `<p class="field-hint">连续失败：${source.consecutive_failures} 次。</p>` : ''}
    ${minuteRecords?.markup || ''}
    ${!minute && (hasSnapshotId || hasSnapshotHash) ? `<details><summary>记录中的本地快照</summary>
      ${hasSnapshotId ? `<p>快照标识：${esc(source.snapshot_id)}</p>` : ''}
      ${hasSnapshotHash ? `<p>快照内容摘要：${esc(source.snapshot_content_hash)}</p>` : ''}</details>` : ''}
    ${followupScope(source.research_scope, '来源采集范围')}
  </div>`;
}

export function renderResearchFollowup(state) {
  const accountId=state?.account_setup?.account?.account_id;
  const scheduler = record(state?.scheduler);
  const dynamic = record(scheduler?.dynamic_research);
  const news = record(state?.research_team?.news_followup)
    || record(state?.application?.research_team?.news_followup);
  const limited = record(state?.research_team?.limited_analysis)
    || record(state?.application?.research_team?.limited_analysis);
  const sourceRefresh = record(state?.research_team?.source_refresh)
    || record(state?.application?.research_team?.source_refresh);
  if (!dynamic && !news && !limited && !sourceRefresh) return '';
  const delay = value => Number.isSafeInteger(value) && value >= 0 ? `${value} 秒` : '未知（记录未提供）';
  const schedule = dynamic ? `<div class="research-dynamic-schedule"><h3>下一轮研究安排</h3>
    <p>实际下次研究时间：${scheduler?.next_run_at ? esc(when(scheduler.next_run_at)) : '尚未提供合法运行时点'}。</p>
    <p class="field-hint">安排来源：${dynamic.source === 'TEAM' ? '研究团队建议' : dynamic.source === 'SCHEDULE' ? '既有研究计划' : '未知'} · 允许间隔 ${delay(dynamic.minimum_delay_seconds)} 至 ${delay(dynamic.maximum_delay_seconds)}。</p>
    ${dynamic.source === 'TEAM' ? `<p class="field-hint">团队建议 ${delay(dynamic.requested_delay_seconds)} · 边界内采用 ${delay(dynamic.effective_delay_seconds)} · 最早 ${dynamic.not_before ? esc(when(dynamic.not_before)) : '未知'}。</p>` : ''}
    ${dynamic.source_task_key ? `<p class="field-hint">建议来自任务 ${esc(dynamic.source_task_key)}。</p>` : ''}
    <p class="field-hint">安排理由：${esc(dynamic.reason || '记录未提供')}。最早时间是研究间隔边界，实际运行时间以调度器返回的合法时点为准。</p></div>` : '';
  let newsMarkup = '';
  if (news) {
    const sourceLabels = {PRESENT:'有新闻或公告记录',NO_EVENT:'本次覆盖内确认无事件',SOURCE_NOT_CONFIGURED:'来源未配置',SOURCE_UNAVAILABLE:'来源获取失败',RIGHTS_UNAVAILABLE:'来源授权不可用',COVERAGE_GAP:'覆盖有缺口'};
    const analysisLabels = {LIMITED_ANALYSIS:'有限新闻分析',PARTIAL:'部分新闻完成有限分析',UNCHANGED:'来源未变化，本轮未重新分析',NOT_NEEDED:'本轮无需模型分析',NOT_READY:'分析未就绪',FAILED:'分析失败'};
    const statusLabels = {OBSERVED:'已检查来源',NOT_READY:'存在来源或运行缺口',RUNNING:'新闻跟踪中',WAITING:'等待检查',FAILED:'检查失败',NOT_RUN:'尚未检查',NOT_CHECKED:'尚未检查',INTERRUPTED:'上轮新闻跟踪中断，未确认完成'};
    const resolutions = record(news.resolutions);
    const findings = Array.isArray(news.analysis?.findings) ? news.analysis.findings.filter(record) : [];
    const skipped = Array.isArray(news.analysis_skipped) ? news.analysis_skipped.filter(record) : [];
    const safeBoundary = news.trade_eligible === false && news.hold_eligible === false;
    newsMarkup = `<div class="research-news-followup"><h3>非交易时段新闻跟踪</h3>
      <p>${esc(statusLabels[news.status] || news.status || '状态未知')} · ${esc(analysisLabels[news.analysis_status] || news.analysis_status || '分析状态未知')}。</p>
      ${followupCheckpointNotice(news)}
      <p class="field-hint">下次新闻检查：${news.next_run_at ? esc(when(news.next_run_at)) : '未知（记录未提供）'} · 本轮模型调用：${news.model_invoked === true ? '已调用' : news.model_invocation_attempted === true ? '已尝试，未确认成功响应' : news.model_invoked === false ? '未调用' : '未知'}。</p>
      ${news.run_id ? `<p class="field-hint">新闻运行 ${esc(news.run_id)}。</p>` : ''}
      <p class="lock-hint">仅新闻角色跟踪，不能作为完整五角色研究、交易决定或 HOLD 观望结论。${safeBoundary ? '' : '资格状态未完整确认。'}新建订单：${Number.isSafeInteger(news.orders_created) && news.orders_created >= 0 ? `${news.orders_created} 笔` : '未知（记录未提供）'}。</p>
      ${followupScope(news.research_scope)}
      <p class="field-hint">局限与缺失：${textList(news.limitations)}</p>
      ${skipped.length ? `<p class="lock-hint">本轮未送模型分析：${skipped.map(row => `${esc(row.instrument_id || '标的未提供')}（${esc(row.reason === 'NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND' ? '原文超出本轮输入上限，未截断正文' : row.reason === 'NEWS_BATCH_INPUT_LIMIT' ? '本批输入额度已用完，后续轮次继续分析' : row.reason || '原因未提供')}）`).join('；')}。这些证券不能视为已完成新闻分析。</p>` : ''}
      ${news.error_code || news.reason_code ? `<p class="lock-hint">原因：${esc(news.error_code || news.reason_code)}</p>` : ''}
      <div class="table-wrap"><table class="data-table"><thead><tr><th>标的</th><th>新闻覆盖</th><th>来源及缺失原因</th></tr></thead><tbody>${resolutions && Object.keys(resolutions).length ? Object.entries(resolutions).map(([symbol, raw]) => {
        const resolution = record(raw) || {};
        return `<tr><td>${esc(symbol)}</td><td>${esc(sourceLabels[resolution.status] || resolution.status || '未知')}</td><td>${esc(resolution.provider_contract_id || '来源未提供')} · ${esc(resolution.error_code || '未报告错误码')}<div>${textList(resolution.limitations)}</div></td></tr>`;
      }).join('') : '<tr><td colspan="3">逐证券覆盖记录未提供，不能据此认定无新闻。</td></tr>'}</tbody></table></div>
      ${findings.length ? `<details><summary>查看有限新闻分析与来源引用</summary>${findings.map(row => `<article><strong>${esc(row.instrument_id || '标的未提供')}</strong><p>${esc(row.summary || '未提供摘要')}</p><p class="field-hint">来源引用：${textList(row.evidence_refs)}；局限：${textList(row.limitations)}</p></article>`).join('')}</details>`
        : archivedFollowup(news) ? '<p class="field-hint">新闻分析内容保存在研究档案，此处仅恢复状态与安排。</p>'
          : '<p class="field-hint">本条记录没有模型分析内容；是否存在新闻以各证券的来源覆盖为准。</p>'}</div>`;
  }
  return `<section class="card research-followup" aria-label="研究安排与有限分析跟踪">${schedule}${sourceRefreshMarkup(sourceRefresh,accountId)}${limitedAnalysisMarkup(limited,accountId)}${newsMarkup}</section>`;
}

function automaticAcceptanceText(status) {
  return ({
    COMPLETED: '自动接受处理完成',
    PARTIAL: '自动接受处理部分失败',
    FAILED: '自动接受处理失败',
  })[status] || (typeof status === 'string' && status
    ? `自动接受状态未知（${status}）`
    : '自动接受处理状态未提供（未知）');
}

function acceptanceReceiptText(acceptance) {
  if (!acceptance) return '没有对应的自动接受回执（未知）';
  const sizing = acceptance.sizing && typeof acceptance.sizing === 'object' ? acceptance.sizing : null;
  const receipt = acceptance.receipt && typeof acceptance.receipt === 'object' ? acceptance.receipt : null;
  const plannedConstraint = sizing?.clipping_reason
    ? ` · 后端计划约束 ${sizingReasonText(sizing.clipping_reason)}（${sizing.clipping_reason}）` : '';
  if (acceptance.status === 'ACCEPTED') {
    return `权威 Paper 账本已接受，尚非成交${plannedConstraint}`;
  }
  if (acceptance.status === 'FILLED') {
    return `FILLED 成交回执（仅此行回执，不代表最新账本状态）${plannedConstraint}`;
  }
  if (acceptance.status === 'NO_FILL') {
    return `NO_FILL 回执（本次处理未确认成交，不代表最新账本状态）${plannedConstraint}`;
  }
  if (acceptance.status === 'NO_EVENT') {
    return `NO_EVENT 回执（本次处理没有可用行情事件，不代表最新账本状态）${plannedConstraint}`;
  }
  if (acceptance.status === 'NO_ORDER') {
    const reason = receipt?.reason_code || sizing?.clipping_reason || '原因未知';
    return `NO_ORDER 回执：本轮未生成委托：${sizingReasonText(reason)}（${reason}）`;
  }
  if (acceptance.status === 'ERROR') {
    const reason = acceptance.error?.code || '原因未知';
    return `ERROR 回执：该次自动处理失败，订单状态请查账本；${sizingReasonText(reason)}（${reason}）`;
  }
  if (acceptance.status === 'HOLD') return 'HOLD 回执：观望，没有创建委托';
  return `未知回执状态（${acceptance.status || '未提供'}）`;
}

function plannedQuantityText(acceptance) {
  const quantity = acceptance?.sizing?.planned_quantity;
  return Number.isSafeInteger(quantity) && quantity >= 0
    ? `后端计划 ${quantity} 股`
    : '后端计划数量未知';
}

function scopeCount(scope, key) {
  const value = scope?.[key];
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function scopeSamples(scope, key) {
  const values = Array.isArray(scope?.[key])
    ? scope[key].filter((value) => typeof value === 'string' && value.trim()) : null;
  if (!values?.length) return '';
  const shown = values.slice(0, 8).map((value) => esc(value)).join('、');
  const remainder = values.length > 8 ? `，另有 ${num(values.length - 8)} 项未展开` : '';
  return `（样本：${shown}${remainder}）`;
}

function scopeSampleLine(scope, label, key) {
  const samples = scopeSamples(scope, key);
  return samples ? `<div class="field-hint">${esc(label)}${samples}</div>` : '';
}

function scopeCountText(scope, key, unit = '只') {
  const count = scopeCount(scope, key);
  return count === null ? '未知（记录未提供）' : `${num(count)} ${unit}`;
}

function quoteCoverageText(value) {
  if (typeof value !== 'string' || !value) return '未知（记录未提供）';
  const label = ({ COMPLETE: '完整', PARTIAL: '部分', UNAVAILABLE: '不可用' })[value];
  return label ? `${label}（${esc(value)}）` : `状态未知（${esc(value)}）`;
}

function sourceCoverageText(value) {
  if (value === 'SOURCE_COMPLETE') return `完整（${esc(value)}）`;
  if (typeof value === 'string' && value.startsWith('SOURCE_PARTIAL:')) {
    return `部分，${esc(value.slice('SOURCE_PARTIAL:'.length))}（${esc(value)}）`;
  }
  if (typeof value === 'string' && value.startsWith('SOURCE_UNAVAILABLE:')) {
    return `不可用，${esc(value.slice('SOURCE_UNAVAILABLE:'.length))}（${esc(value)}）`;
  }
  return esc(value);
}

function detailCandidateMissingText(scope) {
  const count = scopeCount(scope, 'detail_snapshot_missing_count');
  if (count !== null) {
    return `明细日线缺失 ${num(count)} 只${scopeSamples(scope, 'detail_snapshot_missing_samples')}`;
  }
  const legacyCount = scopeCount(scope, 'detail_snapshot_unsupported_count');
  if (legacyCount !== null) {
    return `明细日线缺失：未知（旧记录仅有 unsupported 标记 ${num(legacyCount)} 只，无法区分市场不支持与日线缺失）${scopeSamples(scope, 'detail_snapshot_unsupported_samples')}`;
  }
  return '明细日线缺失：未知（记录未提供）';
}

function scopePartitions(scope, key, label, idField, valueField) {
  if (!Object.prototype.hasOwnProperty.call(scope, key)) {
    return `<div class="field-hint">${esc(label)}：未知（记录未提供）</div>`;
  }
  if (!Array.isArray(scope[key])) {
    return `<div class="field-hint">${esc(label)}：记录未返回可读分区状态</div>`;
  }
  if (scope[key].length === 0) {
    const emptyText = key === 'source_gaps' ? '本条记录未报告分区缺口' : '记录未返回分区覆盖项';
    return `<div class="field-hint">${esc(label)}：${emptyText}</div>`;
  }
  const rows = scope[key].filter((item) => item && typeof item === 'object'
    && typeof item[idField] === 'string' && typeof item[valueField] === 'string');
  if (!rows.length) return `<div class="field-hint">${esc(label)}：记录未提供可识别的分区状态</div>`;
  const shown = rows.slice(0, 8)
    .map((item) => `${esc(item[idField])}：${key === 'source_coverage'
      ? sourceCoverageText(item[valueField]) : esc(item[valueField])}`).join(' · ');
  const remainder = rows.length > 8 ? ` · 另有 ${num(rows.length - 8)} 个分区未展开` : '';
  const className = key === 'source_gaps' ? 'lock-hint' : 'field-hint';
  return `<div class="${className}">${esc(label)}：${shown}${remainder}</div>`;
}

function scopeStatusText(value) {
  return ({ AVAILABLE: '本轮检查范围内日线可用', PARTIAL: '日线覆盖不完整',
    UNAVAILABLE: '无法确认日线覆盖', NOT_CHECKED: '本轮未检查日线覆盖' })[value]
    || (typeof value === 'string' && value ? `状态未知（${esc(value)}）` : '未知（记录未提供）');
}

function dailyScopeStatusText(value) {
  if (value === 'WAITING') return '等待中';
  if (value === 'FAILED' || value === 'BLOCKED') return '失败或阻断';
  if (value === 'NOT_READY' || value === 'UNAVAILABLE') return '条件尚未确认';
  return typeof value === 'string' && value ? `未知状态（${esc(value)}）` : '未知（记录未提供）';
}

function researchCompletionScope(scope, { failed, limited, succeeded }) {
  // These are the original runner's lists, not counts inferred from quotes,
  // candidates or intents. In particular, several missing kinds can name one security.
  const text = value => typeof value === 'string' && value.trim().length > 0;
  const completed = Array.isArray(scope?.completed_instruments)
    && scope.completed_instruments.every(text)
    && new Set(scope.completed_instruments).size === scope.completed_instruments.length
    ? scope.completed_instruments : null;
  const unavailable = Array.isArray(scope?.unavailable)
    && scope.unavailable.every(row => record(row) && text(row.instrument_id) && text(row.kind))
    ? scope.unavailable : null;
  const excluded = unavailable ? new Set(unavailable.map(row => row.instrument_id)) : null;
  const conflict = completed?.some(symbol => excluded?.has(symbol));
  const partial = scope?.analysis_status === 'PARTIAL_SCOPE';
  const subsetCompleted = partial && succeeded && !failed && !limited
    && completed?.length > 0 && excluded?.size > 0 && !conflict;
  const completionKnown = succeeded && !failed && !limited && completed !== null
    && !conflict && (!partial || subsetCompleted);
  const kinds = { MARKET: '行情', FINANCIAL: '财务', NEWS_ANNOUNCEMENT: '新闻／公告', REQUIRED_EVIDENCE: '所需' };
  const title = failed ? '本轮失败或被阻断，不能确认完整研究范围。'
    : limited ? '本轮全部仅为有限分析，没有形成完整研究或交易意图。'
      : subsetCompleted ? '完整子集完成：仅下列完成标的完成了完整研究，其余标的未纳入；不代表全部候选或全市场完成。'
        : partial ? '本轮记录为部分范围，完成／排除明细尚不能完整确认。'
          : '本次研究的完成与排除范围';
  const completedText = completionKnown
    ? `本次完成研究：${completed.length} 只。标的：${completed.length ? completed.map(esc).join('、') : '原记录为空名单'}。`
    : limited && completed?.length === 0
      ? '本次完成完整研究：0 只（原记录为空名单）；有限分析不计作完整研究。'
      : failed || limited
        ? '本次完成范围未确认；不采用与失败或有限分析状态冲突的完成名单。'
        : '本次完成范围未提供或格式无效，不能由候选、报价或意图数量推定完成数量。';
  const excludedText = unavailable && !conflict
    ? `<p class="field-hint">未进入完整研究：${excluded.size} 只（仅按本条排除名单计数）。</p>
      ${unavailable.length ? `<ul>${unavailable.map(row => `<li>${esc(row.instrument_id)}：${Object.hasOwn(kinds, row.kind) ? `${kinds[row.kind]}证据缺失或不可用` : '证据领域未知'}（${esc(row.kind)}）</li>`).join('')}</ul>` : '<p class="field-hint">原记录的排除名单为空；不据此推定全市场覆盖。</p>'}`
    : '<p class="field-hint">本次排除范围未提供或格式无效，排除数量未知。</p>';
  return {
    subsetCompleted, completed,
    html: `<aside class="research-completion-scope" aria-label="本次研究完成与排除范围">
      <p class="lock-hint">${title}</p><p class="field-hint">${completedText}</p>${excludedText}
      ${conflict ? '<p class="lock-hint">完成与排除名单存在冲突，不能确认本次范围。</p>' : ''}
      <p class="field-hint">缺失或不可用证据不等于 HOLD 观望。完成研究不代表可交易、已接受委托或已成交；处理结果仍以逐项回执为准。</p>
    </aside>`,
  };
}

function scopeText(scope) {
  if (!scope || typeof scope !== 'object' || Array.isArray(scope)) return '';
  const summary = `研究范围 ${num(scope.authorized_count)} 只 · 候选 ${num(scope.candidate_count)} 只 · 报价有效 ${num(scope.fresh_count)} 只`;
  const reasonText = typeof scope.reason_code === 'string' ? scope.reason_code
    : scope.reason_code == null ? '' : JSON.stringify(scope.reason_code);
  const reason = reasonText ? ` · ${esc(reasonText)}` : '';
  const dailyGuidance = dailySourceGuidance(scope.reason_code);
  const dailyScopeStatus = dailyGuidance
    ? `<div class="lock-hint">账户日线范围状态：${dailyScopeStatusText(scope.scope_status)}。${esc(dailyGuidance)} 原始原因码：${esc(reasonText || '未知（记录未提供）')}。</div>`
    : '';
  const quoteMetrics = [
    ['现货返回', 'quote_raw_count', '条'], ['已匹配', 'matched_count', '只'],
    ['有效', 'fresh_count', '只'], ['缺失', 'missing_count', '只'],
    ['过期', 'stale_count', '只'], ['无效', 'invalid_count', '只'],
    ['未授权', 'unauthorized_count', '只'], ['不支持的交易所标的', 'unsupported_exchange_symbol_count', '只'],
  ].map(([label, key, unit]) => `${label} ${scopeCountText(scope, key, unit)}`).join(' · ');
  const quoteCoverage = quoteCoverageText(scope.quote_coverage);
  const quoteProvider = typeof scope.quote_provider_id === 'string' && scope.quote_provider_id
    ? esc(scope.quote_provider_id) : '未知（记录未提供）';
  const quoteTime = scope.quote_observed_at
    ? ` · 报价观察时间 ${esc(when(scope.quote_observed_at))}` : ' · 报价观察时间未知（记录未提供）';
  const detailStatus = scopeStatusText(scope.detail_snapshot_coverage_status);
  const detailMetrics = [
    `明细日线已检查 ${scopeCountText(scope, 'detail_snapshot_checked_count')}`,
    detailCandidateMissingText(scope),
    `明细日线未确认 ${scopeCountText(scope, 'detail_snapshot_unverified_count')}${scopeSamples(scope, 'detail_snapshot_unverified_samples')}`,
    `本轮额度/轮转未检查的候选 ${scopeCountText(scope, 'detail_snapshot_unchecked_candidate_count')}${scopeSamples(scope, 'detail_snapshot_unchecked_candidate_samples')}`,
    `风险标的明细缺失 ${scopeCountText(scope, 'detail_snapshot_unsupported_risk_count')}${scopeSamples(scope, 'detail_snapshot_unsupported_risk_samples')}`,
    `风险标的明细未确认 ${scopeCountText(scope, 'detail_snapshot_unverified_risk_count')}${scopeSamples(scope, 'detail_snapshot_unverified_risk_samples')}`,
    `本轮额度/轮转未检查的风险标的 ${scopeCountText(scope, 'detail_snapshot_unchecked_risk_count')}${scopeSamples(scope, 'detail_snapshot_unchecked_risk_samples')}`,
    `风险标的尚无可用明细日线 ${scopeCountText(scope, 'detail_snapshot_unavailable_risk_count')}${scopeSamples(scope, 'detail_snapshot_unavailable_risk_samples')}`,
  ].map((line) => `<div class="field-hint">${line}</div>`).join('');
  const quoteSamples = [
    scopeSampleLine(scope, '报价缺失标的', 'missing_symbol_samples'),
    scopeSampleLine(scope, '不支持的交易所标的', 'unsupported_exchange_samples'),
  ].join('');
  const detailProbeCodes = [];
  if (Array.isArray(scope.detail_snapshot_unverified_reason_codes)) {
    detailProbeCodes.push(...scope.detail_snapshot_unverified_reason_codes
      .filter((value) => typeof value === 'string' && value.trim()));
  }
  if (typeof scope.detail_snapshot_probe_error_code === 'string' && scope.detail_snapshot_probe_error_code) {
    detailProbeCodes.push(scope.detail_snapshot_probe_error_code);
  }
  const uniqueDetailProbeCodes = [...new Set(detailProbeCodes)];
  const detailProbeStatus = Object.prototype.hasOwnProperty.call(scope, 'detail_snapshot_probe_error_code')
    || Object.prototype.hasOwnProperty.call(scope, 'detail_snapshot_unverified_reason_codes')
    ? `<div class="field-hint">明细核验来源错误码：${uniqueDetailProbeCodes.length
      ? uniqueDetailProbeCodes.map((value) => esc(value)).join('、') : '本条记录未报告错误码'}</div>`
    : '<div class="field-hint">明细核验错误码：未知（记录未提供）</div>';
  const unavailableRiskCount = scopeCount(scope, 'detail_snapshot_unavailable_risk_count');
  const waitingForRiskData = scope.scope_status === 'WAITING' && unavailableRiskCount !== null
    && unavailableRiskCount > 0
    ? `<div class="lock-hint">风险标的尚无可用明细日线，本轮研究正在等待数据；具体标的见上方样本。</div>` : '';
  const eligibility = [
    ['paper_data_eligible', scope.paper_data_eligible],
    ['execution_authority', scope.execution_authority],
  ].map(([key, value]) => `${key}=${typeof value === 'boolean' ? value : '未知（记录未提供）'}`).join(' · ');
  return `<div class="field-hint">${summary}${reason}</div>${dailyScopeStatus}
    <div class="field-hint">现货报价筛选：覆盖 ${quoteCoverage} · 来源 ${quoteProvider}${quoteTime}</div>
    <div class="field-hint">现货报价明细：${quoteMetrics}</div>
    ${quoteSamples}
    ${scopePartitions(scope, 'source_coverage', '来源分区覆盖', 'partition_id', 'coverage')}
    ${scopePartitions(scope, 'source_gaps', '来源分区缺口', 'partition_id', 'error_code')}
    <div class="field-hint">明细日线状态：${detailStatus}</div>
    ${detailMetrics}${detailProbeStatus}${waitingForRiskData}
    <div class="field-hint">来源资格标记：${eligibility}。现货报价和日线仅作为研究输入；即使本轮可用，也不代表分钟行情覆盖、Paper 撮合资格或成交已确认。</div>`;
}

function taskError(task, outcome) {
  if (outcome?.status === 'SKIPPED') return outcome.skip_reason || outcome.reason_code || '本轮研究被跳过';
  if (['FAILED', 'BLOCKED'].includes(outcome?.status) || ['FAILED', 'BLOCKED'].includes(task?.status)) {
    const reason = outcome?.runner_reason || outcome?.error?.code || outcome?.code || outcome?.reason_code;
    if (typeof reason === 'string' && reason.trim()) return reason;
  }
  const error = outcome?.error ?? task?.error;
  if (typeof error === 'string' && error.trim()) return error;
  if (error && typeof error === 'object') {
    return [error.code, error.message].filter((value) => typeof value === 'string' && value.trim()).join('：');
  }
  if (['FAILED', 'SKIPPED'].includes(task?.status)) return outcome?.reason_code || outcome?.reason || task?.status;
  return '';
}

export function hasFailedResearchOutcome(state) {
  const task = state?.scheduler?.last_task;
  const outcome = record(task?.outcome);
  return ['FAILED', 'BLOCKED'].includes(outcome?.status)
    || ['FAILED', 'BLOCKED'].includes(task?.status);
}

export function failedResearchReference(state) {
  const outcome = record(state?.scheduler?.last_task?.outcome);
  if (!outcome) return null;
  const task = state?.scheduler?.last_task;
  const runId = outcome.team_run_id;
  const accountId = state?.account_setup?.account?.account_id;
  const complete = typeof runId === 'string' && /^TEAMRUN2-[0-9a-f]{24}$/.test(runId)
    && typeof outcome.task_id === 'string' && outcome.task_id === task?.task_key
    && typeof outcome.team_binding_hash === 'string' && /^[0-9a-f]{64}$/.test(outcome.team_binding_hash)
    && typeof outcome.snapshot_id === 'string' && outcome.snapshot_id.length > 0
    && typeof outcome.snapshot_hash === 'string' && /^[0-9a-f]{64}$/.test(outcome.snapshot_hash)
    && ['FAILED', 'BLOCKED'].includes(outcome.team_run_status)
    && typeof outcome.runner_reason === 'string' && /^[A-Z][A-Z0-9_]{0,119}$/.test(outcome.runner_reason)
    && outcome.status === 'FAILED' && task?.status === 'FAILED'
    && typeof accountId === 'string' && accountId.length > 0;
  return complete ? { accountId, runId, taskId: outcome.task_id, bindingHash: outcome.team_binding_hash,
    snapshotId: outcome.snapshot_id, snapshotHash: outcome.snapshot_hash,
    status: outcome.team_run_status, errorCode: outcome.runner_reason } : null;
}

function failedTeamReference(state, outcome) {
  const runId = outcome.team_run_id;
  const accountId = state?.account_setup?.account?.account_id;
  const complete = failedResearchReference(state) !== null;
  const validation = record(state?.scheduler?.team_reference_validation);
  const verification = !runId ? '无原团队记录引用'
    : !complete ? '未核验：引用字段不完整或与本任务不符'
      : validation?.status === 'VERIFIED' ? '后端调度器引用已核验（VERIFIED）'
        : validation?.status === 'UNVERIFIED' ? '未核验（UNVERIFIED）'
          : '未知（记录未提供核验状态）';
  const runStatus = ({ BLOCKED: '已阻断（BLOCKED）', FAILED: '失败（FAILED）' })[outcome.team_run_status]
    || (outcome.team_run_status ? `未知（${outcome.team_run_status}）` : '未知（记录未提供）');
  const locate = complete && typeof accountId === 'string' && accountId
    ? `<button class="btn" type="button" data-act="archive-locate-team-run"
        data-account-id="${esc(accountId)}" data-team-run-id="${esc(runId)}"
        data-team-task-id="${esc(outcome.task_id)}" data-team-binding-hash="${esc(outcome.team_binding_hash)}"
        data-team-snapshot-id="${esc(outcome.snapshot_id)}" data-team-snapshot-hash="${esc(outcome.snapshot_hash)}"
        data-team-run-status="${esc(outcome.team_run_status)}" data-team-error-code="${esc(outcome.runner_reason)}">定位原团队记录</button>`
    : '<p class="field-hint">当前无法定位对应团队记录；不会用最新记录代替本次失败。</p>';
  return `<aside class="research-failed-reference" aria-label="失败研究的原团队记录">
    <p>团队运行记录：${esc(runId || '未提供')} · 原团队状态：${esc(runStatus)}</p>
    <p>引用核验：${esc(verification)}。</p>
    ${validation?.status === 'UNVERIFIED' && runId ? '<p class="lock-hint">尚不能确认此引用与原档案一致；定位后以原档案的核验结果为准。</p>' : ''}
    ${locate}<details><summary>任务与快照绑定详情</summary>
      <p>任务：${esc(outcome.task_id || '未提供')} · 包装错误码：${esc(outcome.code || '未提供')}</p>
      <p>团队绑定摘要：${esc(outcome.team_binding_hash || '未提供')}</p>
      <p>快照引用：${esc(outcome.snapshot_id || '未提供')} · 内容摘要：${esc(outcome.snapshot_hash || '未提供')}</p>
    </details></aside>`;
}

function outcomeProvenanceText(outcome, state, failed) {
  if (failed) return failedTeamReference(state, outcome);
  const aiVerification = typeof outcome.model_real_ai_verified === 'boolean'
    ? (outcome.model_real_ai_verified ? '已核验' : '未核验')
    : '未知（记录未提供）';
  const values = [
    `结果编号 ${outcome.result_id || '未提供'}`,
    `输入数据集 ${outcome.snapshot_id || '未提供'}`,
    `数据来源 ${outcome.data_origin || '未提供'}`,
    `模型提供方 ${outcome.provider_id || '未提供'}`,
    `模型 ${outcome.model || '未提供'}`,
    `模型身份核验 ${aiVerification}`,
  ];
  return `<div class="field-hint">${values.map((value) => esc(value)).join(' · ')}</div>`;
}

export function renderAllMarketResearchOutcome(state, { heading = 'AI 建议', eyebrow = 'AI 当前动作' } = {}) {
  const task = state?.scheduler?.last_task || null;
  const outcome = task?.outcome && typeof task.outcome === 'object' && !Array.isArray(task.outcome)
    ? task.outcome : null;
  const summaries = Array.isArray(outcome?.intent_summaries) ? outcome.intent_summaries : [];
  const acceptances = Array.isArray(outcome?.automatic_acceptances) ? outcome.automatic_acceptances : [];
  const researchCompletedAt = outcome?.research_completed_at;
  const failed = hasFailedResearchOutcome(state);
  const scope = record(outcome?.research_scope);
  const limited = !failed && (task?.status === 'LIMITED_ANALYSIS' || outcome?.status === 'LIMITED_ANALYSIS'
    || scope?.analysis_status === 'LIMITED_ANALYSIS');
  const succeeded = ['SUCCEEDED', 'COMPLETED'].includes(task?.status)
    && (outcome?.status == null || ['SUCCEEDED', 'COMPLETED'].includes(outcome.status));
  const completion = researchCompletionScope(scope, { failed, limited, succeeded });
  const partial = scope?.analysis_status === 'PARTIAL_SCOPE';
  const visibleSummaries = partial
    ? completion.subsetCompleted ? summaries.filter(summary => completion.completed.includes(summary?.instrument_id)) : []
    : summaries;
  const taskIdentity = task?.task_key || task?.task_id || outcome?.task_id;
  const researchStatus = failed ? taskStatusText('FAILED') : limited ? taskStatusText('LIMITED_ANALYSIS')
    : partial ? completion.subsetCompleted ? '完整子集完成' : '部分范围待确认'
      : succeeded ? taskStatusText('SUCCEEDED')
        : taskStatusText(['SUCCEEDED', 'COMPLETED'].includes(outcome?.status) ? null : outcome?.status);
  const status = `调度状态：${taskStatusText(task?.status)} · 研究状态：${researchStatus}${limited || failed || (partial && !completion.subsetCompleted) ? '' : ` · ${automaticAcceptanceText(outcome?.automatic_acceptance)}`}`;
  const error = taskError(task, outcome);
  const intentRows = failed ? `<div class="lock-hint">本轮研究失败，已保存的角色进度仍可核对；本轮不能作为完整研究或新的交易意图。</div>
    ${followupReasonGuidance({ status: 'FAILED', reason_code: error }, 'model')}`
    : limited ? finiteAnalysisNotice(outcome) : visibleSummaries.length ? visibleSummaries.map((summary) => {
    const instrument = typeof summary?.instrument_id === 'string' ? summary.instrument_id : '';
    const action = typeof summary?.action === 'string' ? summary.action : '';
    const target = percentWeight(summary?.target_weight_bps);
    const acceptance = acceptances.find((item) => item?.instrument_id === instrument);
    const rationale = typeof summary?.rationale === 'string' && summary.rationale.trim()
      ? summary.rationale : '本轮没有可展示的结构化理由。';
    return `<article class="research-outcome-intent"><div class="decision-action">${esc(ACTION_LABELS[action] || action || '未知动作')}</div>
      <div class="fl-hint">标的 ${esc(instrument || '未提供')} · 当前权重 ${esc(weightOrDash(summary?.current_weight_bps))}</div>
      <div class="decision-rationale"><span class="field-hint">理由</span><p>${esc(rationale)}</p></div>
      ${action === 'HOLD' ? '<div class="field-hint">本条明确记录 HOLD 观望意图，不是用缺数据代替观望结论。</div>' : ''}
      <dl class="decision-weights"><div><dt>目标仓位</dt><dd>${esc(target)}</dd></div><div><dt>该次处理回执</dt><dd>${esc(acceptanceReceiptText(acceptance))}</dd></div><div><dt>后端计划数量</dt><dd>${esc(plannedQuantityText(acceptance))}</dd></div></dl>
      ${summary?.expires_at ? `<div class="field-hint">意图有效至 ${esc(when(summary.expires_at))}。</div>` : ''}</article>`;
  }).join('') : `<p class="field-hint">${partial ? '本次完成范围没有可对应的结构化意图摘要；不为排除或未知标的补充 HOLD。' : outcome ? '本轮没有可展示的结构化意图摘要。' : task ? '任务记录尚未提供结果内容。' : '等待首次全市场研究任务。'}</p>`;
  const taskMeta = task
    ? `调度任务 ${esc(taskIdentity || '编号未提供')}${outcome?.task_id && outcome.task_id !== taskIdentity ? ` · 研究编号 ${esc(outcome.task_id)}` : ''} · ${esc(status)}`
    : '尚无调度器任务记录。';
  const latestReason = outcome?.research_scope?.scope_status === 'WAITING'
    ? `<div class="lock-hint">${esc(outcome.research_scope.reason_code || '等待有效行情')}。</div>` : '';
  return `<section class="card terminal-decision research-outcome"><div class="card-h"><div><span class="eyebrow">${esc(eyebrow)}</span><h2>${esc(heading)}</h2><div class="sub">只读显示 Paper 调度器最近一次已记录的研究结果及其实际范围。</div></div></div>
    <div class="lock-hint">${taskMeta}</div>
    ${outcome || failed ? outcomeProvenanceText(outcome || {}, state, failed) : ''}
    ${task?.scheduled_for ? `<div class="field-hint">计划运行 ${esc(when(task.scheduled_for))}。</div>` : ''}
    ${task?.started_at ? `<div class="field-hint">调度开始 ${esc(when(task.started_at))}。</div>` : ''}
    ${task?.finished_at ? `<div class="field-hint">调度结束 ${esc(when(task.finished_at))}。</div>` : ''}
    ${outcome || failed ? completion.html : ''}
    ${scopeText(outcome?.research_scope)}
    ${intentRows}${error ? `<div class="lock-hint">任务失败或跳过原因：${esc(error)}</div>` : ''}${latestReason}
    ${researchCompletedAt ? `<div class="field-hint">${failed ? '研究记录时间' : limited ? '有限分析记录时间' : '研究完成时间'} ${esc(when(researchCompletedAt))}。</div>` : ''}
  </section>`;
}
