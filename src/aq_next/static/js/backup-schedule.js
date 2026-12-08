const schema = 'AQN-PROFILE-BACKUP-SCHEDULE/1';
const states = { queued: '等待备份', busy: '备份进行中', succeeded: '最近备份成功', failed: '备份未完成' };
const bundlePattern = /^profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export function describeBackupFailure(code) {
  if (typeof code !== 'string' || !/^[A-Z0-9_]{1,96}$/.test(code)) return '';
  const actions = {
    PROFILE_BACKUP_AUTHORITY_UNAVAILABLE: '本机备份校验服务尚不可用；请先初始化校验服务，再重新检查备份。',
    PROFILE_CUT_AUTHORITY_UNAVAILABLE: '本机备份校验服务尚不可用；请先初始化校验服务，再重新检查备份。',
    PROFILE_CUT_AUTHORITY_TAMPERED: '本机备份校验记录损坏或无法验证；请保留原目录和备份，联系维护人员处理。',
    PROFILE_BACKUP_STORAGE_UNAVAILABLE: '备份目录无法读写；请检查磁盘空间和目录访问权限，再读取状态。',
    PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE: '自动备份状态未能保存；请检查磁盘空间和目录权限，再读取状态。已有备份编号仍须单独检查。',
    PROFILE_BACKUP_SCHEDULE_STATE_INVALID: '自动备份记录损坏，自动任务已停止；请保留记录并联系维护人员，仍可尝试手动创建备份。',
    PROFILE_BACKUP_BUNDLE_NOT_FOUND: '所选备份已不在本机清单中；请刷新清单并重新选择。',
    PROFILE_RESTORE_TARGET_OPEN_UNAVAILABLE: '当前宿主不能打开恢复目标；请通过 Windows 桌面程序打开目标后继续核验。',
    PROFILE_RESTORE_SOURCE_INELIGIBLE: '来源备份未通过当前恢复检查；请重新检查所选备份并处理列出的原因。',
    PROFILE_RESTORE_NOT_PENDING: '当前窗口不是待完成的恢复目标；请读取目标状态，并从该目标窗口继续操作。',
    PROFILE_RESTORE_PENDING: '当前账户仍待恢复核验；请在恢复目标完成步骤中选择原备份并继续核验。',
    PROFILE_RESTORE_BUNDLE_MISMATCH: '所选备份与恢复目标不匹配；请改选创建该目标时使用的备份。',
    PROFILE_TRANSFER_STATE_INVALID: '原迁移记录、恢复完成记录或账户绑定未能一致核验；请保留原目录与标记，读取当前状态后排查，不能通过删除标记继续。',
    PROFILE_TRANSFER_RESTORED_SOURCE_NOT_STOPPED: '再次移交要求当前窗口是已完成原恢复核验、运行资源尚未打开的目标账户；请先读取原恢复完成状态。',
    PROFILE_TRANSFER_SOURCE_NOT_PREPARED: '尚未为本次移交准备新源；请先独立核对新的目标请求，再准备移交。旧移交包可从历史包入口读取。',
    PROFILE_TRANSFER_TARGET_CONFIRMATION_REQUIRED: '目标请求与独立填写的摘要不一致；请从目标电脑重新核对，未确认前不会准备移交。',
    PROFILE_TRANSFER_SOURCE_CONFIRMATION_REQUIRED: '来源移交包与独立填写的摘要不一致；请从源电脑重新核对，未确认前不会导入。',
    PROFILE_TRANSFER_TARGET_NOT_DISTINCT: '接收请求来自当前本机校验服务；请使用下一台电脑独立生成的新请求。',
  };
  let action = actions[code];
  if (!action && (code.endsWith('_BUSY') || code.endsWith('_ADMISSION_LATCHED')
      || (code.includes('SNAPSHOT') && code.endsWith('_TIMEOUT')))) {
    action = '账户正在处理写入或安全关闭；请等待当前操作结束后读取状态，再决定是否重试。';
  }
  if (!action && (code.includes('HASH_MISMATCH') || code.includes('INTEGRITY_FAILED')
      || code.includes('TAMPERED') || code === 'PROFILE_BACKUP_MANIFEST_INVALID')) {
    action = '备份内容或校验记录不一致；请保留该包用于排查，改选另一份检查通过的备份。';
  }
  return `${action || '本机服务未完成操作；请读取当前状态，并保留诊断码供维护排查。'}（诊断码：${code}）`;
}

export function describeBackupSchedule(value, { preparation = false } = {}) {
  if (!value || value.schema !== schema || !Object.hasOwn(states, value.status)
      || typeof value.closed !== 'boolean' || typeof value.capture_succeeded !== 'boolean') {
    throw new Error('BACKUP_SCHEDULE_RESPONSE_INVALID');
  }
  const ready = preparation && value.can_continue === true && value.status === 'succeeded'
    && value.capture_succeeded === true && value.closed === false
    && value.error_code == null && value.receipt_scope !== 'HISTORICAL_COMMAND_REPLAY'
    && value.current_eligibility !== 'NOT_ESTABLISHED'
    && typeof value.bundle_ref === 'string' && bundlePattern.test(value.bundle_ref);
  const lines = [value.closed ? '备份调度已关闭。' : `${states[value.status]}。`];
  if (value.operation === 'daily') lines.push('任务：当前账户每日备份。');
  if (value.operation === 'upgrade') lines.push('任务：升级前备份。');
  if (value.last_attempt_at) lines.push(`最近尝试：${value.last_attempt_at}`);
  if (value.last_success_at) lines.push(`上次成功：${value.last_success_at}`);
  if (value.last_success_bundle_ref) lines.push(`上次备份编号：${value.last_success_bundle_ref}`);
  if (value.next_attempt_at) lines.push(`下次重试时间：${value.next_attempt_at}`);
  if (typeof value.error_code === 'string' && /^[A-Z0-9_]{1,96}$/.test(value.error_code)) {
    lines.push(describeBackupFailure(value.error_code));
  }
  if (preparation) {
    lines.push(ready
      ? `本次升级前备份已完成：${value.bundle_ref}。尚未安装更新；请按更新包说明安全退出软件后操作。`
      : '升级前备份尚未确认完成，请勿开始升级。');
  } else {
    lines.push('此处仅展示备份状态；历史备份成功不代表本次升级准备已完成。');
  }
  return { text: lines.join('\n'), ready, busy: value.status === 'busy', closed: value.closed };
}

export function mountBackupSchedule(doc, { get, post, isLocked, setBusy }) {
  const parent = doc.querySelector('.profile-backup-settings');
  if (!parent) return null;
  const panel = doc.createElement('section');
  panel.className = 'stack-2';
  panel.setAttribute('aria-label', '自动备份与升级准备');
  panel.innerHTML = `<h4>自动备份与升级准备</h4>
    <p class="field-hint">后台每日自动备份当前账户，忙时稍后重试。升级前可在此准备一份一致备份。</p>
    <div class="button-row"><button class="btn" type="button" data-backup-schedule="refresh">读取自动备份状态</button>
    <button class="btn" type="button" data-backup-schedule="prepare">准备升级前备份</button></div>
    <p class="field-hint" data-backup-schedule="status" role="status" aria-live="polite" style="white-space:pre-wrap">尚未读取自动备份状态。</p>`;
  parent.appendChild(panel);
  const refresh = panel.querySelector('[data-backup-schedule="refresh"]');
  const prepare = panel.querySelector('[data-backup-schedule="prepare"]');
  const status = panel.querySelector('[data-backup-schedule="status"]');
  let pending = false, uncertain = false, serverBusy = false, closed = false;
  function updateControls() {
    const locked = pending || isLocked();
    refresh.disabled = locked;
    prepare.disabled = locked || uncertain || serverBusy || closed;
  }
  async function request(preparation) {
    if (pending || isLocked() || (preparation && (uncertain || serverBusy || closed))) return;
    pending = true;
    setBusy(true);
    updateControls();
    status.textContent = preparation ? '正在创建升级前备份，请等待完成…' : '正在读取当前账户自动备份状态…';
    try {
      const result = preparation
        ? await post('/api/profile-backup/prepare-upgrade', {}, { timeoutMs: 60_000 })
        : await get('/api/profile-backup/schedule', { timeoutMs: 15_000 });
      const rendered = describeBackupSchedule(result, { preparation });
      status.textContent = rendered.text;
      serverBusy = rendered.busy;
      closed = rendered.closed;
      uncertain = false;
    } catch (error) {
      if (preparation) uncertain = true;
      const code = error?.code;
      const safeCode = typeof code === 'string' && /^[A-Z0-9_]{1,96}$/.test(code) ? `（${code}）` : '';
      status.textContent = preparation
        ? `升级前备份结果未确认${safeCode}。请勿开始升级；先读取状态，不会自动重发备份。`
        : `暂时无法读取自动备份状态${safeCode}。可稍后手动读取；不会因此开始备份或升级。`;
      if (safeCode) status.textContent += `\n${describeBackupFailure(code)}`;
    } finally {
      pending = false;
      setBusy(false);
      updateControls();
    }
  }
  refresh.addEventListener('click', () => { void request(false); });
  prepare.addEventListener('click', () => { void request(true); });
  updateControls();
  return { updateControls, refresh: () => request(false) };
}
