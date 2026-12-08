// CONTROLLED DOM checks; optionally consume the original-store read-only DTO.
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { test } from 'node:test';

globalThis.window = { dispatchEvent() {} };
const view = await import('../src/aq_next/static/js/research-archives.js');
let dto;
const calls = [];
globalThis.fetch = async (path) => {
  calls.push(path);
  return { ok: true, json: async () => dto };
};
const fixture = () => ({
  archives: [], source_candidates: [], source_status: { TEAM: { status: 'AVAILABLE' } },
  latest_team_run: { mode: 'OBSERVATION_ONLY', status: 'OBSERVATION_COMPLETED',
    run_id: 'OBS-test', task_id: 'task', limitations: ['finality UNKNOWN <script>'] },
  trace: [{ source_kind: 'TEAM', role_id: 'market_analyst', status: 'COMPLETED',
    content: '<script>unsafe</script>', evidence: { usage: { cached: true } } }],
});

test('observation archive exposes limits and cache provenance without financial commands', async () => {
  dto = fixture();
  await view.refreshArchiveView();
  const html = view.renderArchiveView();
  assert.match(html, /OBSERVATION_ONLY/);
  assert.match(html, /不可据此自动下单/);
  assert.match(html, /复用已保存的模型响应/);
  assert.match(html, /finality UNKNOWN &lt;script&gt;/);
  assert.ok(!html.includes('<script>'));
  assert.deepEqual(calls, ['/api/workbench/research_archives']);
});

test('paused trace retains its run boundary and clears it when the owner becomes unavailable', async () => {
  view.archiveActions['trace-pause']();
  dto = { ...fixture(), latest_team_run: { mode: 'PAPER', status: 'COMPLETED' }, trace: [] };
  await view.refreshArchiveView();
  assert.match(view.renderArchiveView(), /OBSERVATION_ONLY/);
  dto.source_status.TEAM.status = 'UNAVAILABLE';
  await view.refreshArchiveView();
  assert.doesNotMatch(view.renderArchiveView(), /OBSERVATION_ONLY/);
  view.archiveActions['trace-pause']();
});

test('original persisted observation DTO renders all five roles when supplied', async (t) => {
  if (!process.env.AQN_OBSERVATION_VIEW_DTO) return t.skip('No original-store DTO supplied');
  dto = JSON.parse(fs.readFileSync(process.env.AQN_OBSERVATION_VIEW_DTO, 'utf8'));
  assert.equal(dto.source_status.TEAM.status, 'AVAILABLE');
  assert.equal(dto.latest_team_run.mode, 'OBSERVATION_ONLY');
  assert.equal(dto.latest_team_run.status, 'OBSERVATION_COMPLETED');
  const roles = dto.trace.filter(row => row.source_kind === 'TEAM');
  assert.equal(new Set(roles.map(row => row.role_id)).size, 5);
  await view.refreshArchiveView();
  const html = view.renderArchiveView();
  for (const role of roles) assert.ok(html.includes(role.role_id));
  assert.match(html, /五角色观察报告已保存/);
});

test('team renderer labels observation completion and preserves evidence references', () => {
  class Element {
    constructor() { this.children = []; this.dataset = {}; this.textContent = ''; }
    append(...nodes) { this.children.push(...nodes); }
    replaceChildren(...nodes) { this.children = nodes; }
  }
  const context = { document: { createElement: () => new Element() } };
  vm.createContext(context);
  const source = fs.readFileSync(new URL('../src/aq_next/static/js/team-view.js', import.meta.url), 'utf8');
  vm.runInContext(source.replace(/^export /gm, '') + '\nglobalThis.render = renderResearchTeam;', context);
  const host = new Element();
  context.render({ research_team: { roles: [], latest_run: fixture().latest_team_run,
    roles_latest: [{ role_id: 'market_analyst', status: 'COMPLETED',
      evidence_refs: ['LIMITS-ref'], usage: { cached: false } }] } }, host);
  const text = node => [node.textContent, ...node.children.map(text)].join(' ');
  assert.match(text(host), /观察研究已完成/);
  assert.match(text(host), /不可据此自动下单/);
  assert.match(text(host), /LIMITS-ref/);
  assert.match(text(host), /本轮取得新的模型响应/);
});
