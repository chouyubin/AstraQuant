"""Minute reason copy through the original source projection and notification store."""
from copy import deepcopy
import pytest
from aq_next.notifications import AccountNotificationCenter
from aq_next.persistence.profile_lease import ProfileLease
from test_minute_source_refresh_notifications import minute, project
from test_research_followup_notification_consumer import ACCOUNT, NOW, items

CASES = [
    ("IFIND_MINUTE_SOURCE_AUTHENTICITY_UNVERIFIED", "分钟来源证明待核验", "不因此变成保存失败"),
    ("IFIND_MINUTE_MODEL_RIGHTS_UNVERIFIED", "分钟数据模型用途待核验", "保存原始观察不等于获准送入模型"),
    ("IFIND_MINUTE_PARTIAL_SECURITY_SCOPE", "分钟来源覆盖范围有限", "尚未检查的证券不是已失败"),
    ("SOURCE_REFRESH_PARTIAL_SECURITY_COVERAGE", "分钟来源存在逐证券缺口", "不据此否定其他已保存观察"),
    ("HELD_SECURITY_OUTSIDE_CONFIGURED_SOURCE_SCOPE", "部分持仓未纳入来源范围", "不自动扩充范围"),
    ("IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED", "北交所历史查询发现范围有限", "截断不证明历史不存在"),
    ("IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED", "分钟自动采集用途尚未获准", "不能代替自动采集授权"),
    ("IFIND_ANALYSIS_BJ_SECURITY_QUERY_REQUIRED", "北交所证券缺少原检索绑定", "不手填验证标记或猜测代码映射"),
    ("IFIND_SAVED_SECURITY_QUERY_NOT_FOUND", "未发现可用的北交所原查询", "不证明本地历史不存在"),
    ("IFIND_SAVED_SECURITY_QUERY_INVALID", "北交所原查询身份待核对", "不能沿用该候选"),
    ("IFIND_ANALYSIS_TRACKED_SOURCE_REQUIRED", "自动采集来源修订无法核验", "外部环境变量变化不能被当作已追踪"),
    ("IFIND_SOURCE_REVISION_CHANGED", "同花顺来源配置已变化", "旧请求结果不作为当前结果采用"),
    ("IFIND_ANALYSIS_OBSERVATION_INVALID", "分钟观察保存回执待核对", "不把未知当作已保存或已丢失"),
    ("IFIND_ANALYSIS_OBSERVATION_FAILED", "分钟来源处理未完成", "不以此次缺口否定其他已保存观察"),
    ("IFIND_ANALYSIS_NO_OBSERVATION", "本批没有可确认的分钟观察", "不证明本地历史不存在"),
    ("IFIND_MINUTE_NO_DATA", "本次分钟窗口未返回数据", "不代表其他时段或本地历史没有记录"),
]

@pytest.mark.parametrize('code,title,detail', CASES)
def test_actual_minute_reason_has_specific_actionable_copy_without_state_change(tmp_path,code,title,detail):
    report=minute()
    if code in {item[0] for item in CASES[:8]}:
        report['limitations']=[code]
    else:
        report.update(status='NOT_READY',observations=[],limitations=[])
        report['research_scope']['selected_symbols']=['CN.BJ.920001']
        report['missing']=[{'instrument_id':'CN.BJ.920001','code':code}]
    events=project(report)
    assert events[0]['state']=='BLOCKED' and code in events[0]['reason_codes']
    profile=tmp_path/'profile';profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        center=AccountNotificationCenter(profile,lease,ACCOUNT)
        center.ingest_research_followup_notifications(events,now=NOW,windows_enabled=False)
        notice=next(item for item in items(center) if f'原因：{code}。' in item['message'])
        assert notice['title']==title and detail in notice['message']
        assert '不授予模型或交易资格' in notice['message']
        assert '本次研究任务仍未完成' not in notice['message']
        assert '研究所需的服务或模型角色暂不可用' not in notice['message']
        assert notice['source_events'][0]['type']=='RESEARCH_SOURCE_BLOCKED'
        assert notice['importance']=='HIGH'
    assert not list(tmp_path.rglob('*.sqlite3'))


def test_saved_minute_boundary_notices_are_not_rewritten_or_repeated_on_cold_reopen(tmp_path):
    profile=tmp_path/'profile';profile.mkdir();report=minute()
    report['limitations'].append('IFIND_BJ_SELECTION_DISCOVERY_TRUNCATED')
    events=project(report)
    with ProfileLease.acquire(profile) as lease:
        center=AccountNotificationCenter(profile,lease,ACCOUNT)
        center.ingest_research_followup_notifications(events,now=NOW,windows_enabled=False)
        before=deepcopy(items(center))
        assert len(before)==3
        assert {n['title'] for n in before}=={'分钟来源证明待核验','分钟数据模型用途待核验','北交所历史查询发现范围有限'}
    with ProfileLease.acquire(profile) as lease:
        reopened=AccountNotificationCenter(profile,lease,ACCOUNT)
        assert reopened.ingest_research_followup_notifications(events,now=NOW,windows_enabled=False)=={'ingested':0}
        assert items(reopened)==before


def test_local_discovery_progress_is_quiet_but_other_missing_reasons_survive():
    progress = 'IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS'
    report = minute()
    report.update(status='NOT_READY', observations=[], limitations=[], reason_code=progress)
    report['research_scope']['selected_symbols'] = ['CN.BJ.920001']
    report['missing'] = [{'instrument_id': 'CN.BJ.920001', 'code': progress}]
    assert project(report) == []

    report['research_scope'].update(selected_symbols=['CN.BJ.920001','CN.SZ.000001'], total_symbols=2)
    report['missing'].append({'instrument_id':'CN.SZ.000001','code':'IFIND_MINUTE_NO_DATA'})
    event = project(report)[0]
    assert event['state'] == 'BLOCKED'
    assert progress not in event['reason_codes']
    assert 'IFIND_MINUTE_NO_DATA' in event['reason_codes']
