// Read-only recovery notice from the current account's Scheduler projection.
import { esc, when } from './format.js';
const labels = {
  PENDING: '等待团队评估', EVALUATING: '团队正在评估普通恢复',
  WAITING: '继续保持停止，等待下次评估', RESUME_RECOMMENDED: '团队建议恢复，等待恢复条件通过',
  RESUMED: '团队已恢复普通运行', CLEARED_BY_OPERATOR: '本人已操作恢复',
  EMERGENCY_STOP_BLOCKED: '紧急停止禁止自动恢复',
};
const record = value => value && typeof value === 'object' && !Array.isArray(value);
export function renderTeamRecovery(state) {
  const scheduler=state?.scheduler;
  if (scheduler?.emergency_stop != null) {
    const reason=typeof scheduler.emergency_stop.reason==='string' ? `<p>触发原因：${esc(scheduler.emergency_stop.reason)}</p>` : '';
    return `<aside class="lock-hint" aria-live="polite" data-team-recovery="EMERGENCY_STOP_BLOCKED">紧急停止期间团队不会自动解除或恢复；仅你本人可以解除。解除后仍保持普通停止。${reason}</aside>`;
  }
  const recovery=scheduler?.team_recovery;
  if (recovery == null || recovery.status === 'INACTIVE') return '';
  if (!record(recovery) || recovery.schema !== 'AQN-PAPER-TEAM-RECOVERY/1' || !Object.hasOwn(labels,recovery.status)) {
    return '<aside class="field-hint" data-team-recovery="UNKNOWN">普通恢复评估状态暂不可确认，请刷新账户状态。</aside>';
  }
  const notice=record(recovery.notification)?recovery.notification:null;
  // A mismatched notification cannot explain the current pause/stop generation.
  const matched=!recovery.subject || (record(recovery.subject) && notice?.subject_id===recovery.subject.subject_id);
  const reason=matched && typeof notice?.reason==='string'?notice.reason:'当前评估理由尚未提供。';
  const next=typeof recovery.next_attempt_at==='string'?`下次评估：${esc(when(recovery.next_attempt_at))}。`:'';
  const occurred=matched && typeof notice?.occurred_at==='string'?`记录时间：${esc(when(notice.occurred_at))}。`:'';
  const run=matched && typeof notice?.team_run_id==='string'?notice.team_run_id:null;
  const attempt=Number.isSafeInteger(recovery.attempt?.attempt_number)?`第 ${recovery.attempt.attempt_number} 次独立评估。`:'';
  const caution=recovery.status==='RESUMED'
    ? '这是最近一次恢复记录；当前是否运行仍以账户与后台状态为准。'
    : '评估本身不会创建订单；恢复仍须满足已批准策略、风险和账户条件。';
  return `<aside class="field-hint" aria-live="polite" data-team-recovery="${esc(recovery.status)}"><strong>${esc(labels[recovery.status])}</strong><p>${esc(reason)}</p><p>${attempt}${occurred}${next}${caution}</p>${run?`<details><summary>本次研究依据</summary><p>研究编号：${esc(run)}</p><a href="#/team">查看研究团队详情</a></details>`:''}</aside>`;
}
