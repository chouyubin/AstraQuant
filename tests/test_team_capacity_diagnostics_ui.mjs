import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import test from 'node:test';
const source = fs.readFileSync('src/aq_next/static/js/pages/settings.js', 'utf8');
const snippet = source.slice(source.indexOf('function teamModelRoleStatusText('), source.indexOf('function markTeamModelDraftDirty('));
const roles = ['market_analyst', 'fundamental_analyst', 'news_announcement_analyst', 'counter_reviewer', 'synthesizer'];
function config() {
  return {
    team_model_config: {schema:'AQN-TEAM-MODEL-CONFIG/1', roles:roles.map(role_id => ({role_id,override:null,fallbacks:[]}))},
    team_model_status:roles.map(role_id => ({role_id,configuration:'CONFIGURED',readiness:'NOT_READY',reason:'CALL_CAPABILITY_NOT_QUALIFIED'})),
    capacity_diagnostics:{schema:'AQN-TEAM-CAPACITY-DIAGNOSTICS/1',scope:'CONFIGURATION_ONLY',runtime_qualification:'NOT_CHECKED',rows:roles.map(role_id => ({
      role_id,route_index:0,route_kind:'PRIMARY',metadata_status:'OFFICIAL_LIMITS_RECORDED',context_tokens:1048576,
      counter_status:'NOT_QUALIFIED',full_team_readiness:'NOT_ESTABLISHED',
      missing_evidence:['AUDITED_TOKENIZER_TEMPLATE','EXACT_WIRE_TOKEN_COUNTER','CURRENT_ACCOUNT_ROUTE_OWNER_ISSUANCE'],
      next_actions:['CAPACITY_EVIDENCE_REVIEW_REQUIRED','OWNER_QUALIFICATION_REQUIRED'],
    }))},
  };
}
function harness() {
  class Node {
    constructor(){this.children=[];this.dataset={};this.style={};this.textContent='';}
    append(...nodes){this.children.push(...nodes);}
    replaceChildren(...nodes){this.children=nodes;}
    querySelector(selector){
      const match=selector.match(/\[data-(team-model-readiness|team-capacity-diagnostics)="([^"]+)"\]/);
      const key=match?.[1]==='team-model-readiness'?'teamModelReadiness':'teamCapacityDiagnostics';
      const find=node=>node.dataset?.[key]===match?.[2]?node:node.children.map(find).find(Boolean);
      return find(this)||null;
    }
  }
  const list=new Node(),status=new Node();
  const nodes={'team-model-role-list':list,'team-model-config-status':status};
  const context={
    modelDraftDirty:false,teamModelDraftDirty:false,teamModelConfigDraft:null,teamModelConfigError:'',
    TEAM_MODEL_ROLES:roles.map(role=>[role,role]),TEAM_MODEL_CONFIG_SCHEMA:'AQN-TEAM-MODEL-CONFIG/1',TEAM_ROUTE_FIELDS:[],
    $:id=>nodes[id]||null,
    clonePlainObject:obj=>JSON.parse(JSON.stringify(obj)),defaultTeamModelConfig:()=>config().team_model_config,
    globalDefaultTeamRoute:()=>({}),appendTeamRouteField(){},appendTeamFallback(){},
    document:{createElement:()=>new Node(),createTextNode:text=>Object.assign(new Node(),{textContent:text})},
  };
  vm.createContext(context);vm.runInContext(snippet,context);
  return {context,list,status,text:role=>list.querySelector(`[data-team-capacity-diagnostics="${role}"]`).textContent};
}

test('actual role cards render separate primary/fallback gaps without promoting limits',()=>{
  const h=harness(),value=config();
  value.team_model_config.roles[0].fallbacks=[{model_id:'fallback'}];
  value.capacity_diagnostics.rows.splice(1,0,{...value.capacity_diagnostics.rows[0],route_index:1,route_kind:'FALLBACK',metadata_status:'UNKNOWN',context_tokens:null,missing_evidence:['MODEL_CONTEXT_LIMIT_SOURCE'],next_actions:['REVIEW_ROLE_CAPACITY_SOURCE']});
  h.context.renderTeamModelConfig(value);
  const text=h.text(roles[0]);
  assert.match(text,/主路由：已记录官方上限/);
  assert.match(text,/备用 1：来源未知，上下文上限 未知/);
  assert.match(text,/缺少已核验计数器/);
  assert.match(text,/手填上限不能替代/);
  assert.match(text,/完整研究资格尚未核验/);
  assert.equal(h.list.children.length,5);
});

test('draft changes immediately invalidate rendered saved-capacity evidence',()=>{
  const h=harness();h.context.renderTeamModelConfig(config());
  assert.match(h.text(roles[0]),/1048576/);
  h.context.modelDraftDirty=true;h.context.updateTeamModelDraftReadiness();
  for(const role of roles){assert.match(h.text(role),/草稿尚未保存/);assert.doesNotMatch(h.text(role),/1048576/);}
});

test('legacy, bad and duplicated diagnostics never display raw or successful authority',()=>{
  const h=harness(),value=config();
  delete value.capacity_diagnostics;h.context.renderTeamModelConfig(value);
  assert.match(h.text(roles[0]),/容量资料尚未核验/);
  value.capacity_diagnostics=config().capacity_diagnostics;
  value.capacity_diagnostics.rows[0].next_actions=['<script>secret</script>'];
  h.context.renderTeamModelConfig(value);
  assert.doesNotMatch(h.text(roles[0]),/script|secret/);
  value.capacity_diagnostics.rows.push(value.capacity_diagnostics.rows[0]);
  h.context.renderTeamModelConfig(value);
  assert.match(h.text(roles[0]),/路由不一致/);
  value.capacity_diagnostics.rows.pop();value.capacity_diagnostics.rows[0].full_team_readiness='READY';
  h.context.renderTeamModelConfig(value);
  assert.match(h.text(roles[0]),/尚未核验/);
});
