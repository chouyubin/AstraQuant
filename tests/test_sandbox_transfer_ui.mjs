import test from 'node:test';
import assert from 'node:assert/strict';
import { renderLocalSandboxControlBanner } from '../src/aq_next/static/js/views/local-sandbox.js';

test('migrated sandbox warns about dual copies and shows explicit reacquire command', () => {
  const html = renderLocalSandboxControlBanner({
    local_sandbox: {
      enabled: true, active: false, status: 'PAUSED', sandbox_day: '2026-12-05',
      multi_agent: {
        autopilot: { enabled: false, execution_mode: 'SEMI_AUTO' },
        transfer_control: {
          state: 'RECEIVED_MANUAL', transfer_id: '01234567-89ab-4cde-8fab-0123456789ab',
          account_id: 'sandbox-default', exported_at: '2026-12-05T12:00:00+00:00',
        },
      },
    },
  });
  assert.match(html, /另一设备可能仍保有副本/);
  assert.match(html, /QuantVista-Simulation-x64\.exe --sandbox-transfer-reacquire 01234567-89ab-4cde-8fab-0123456789ab/);
  assert.match(html, /保持暂停和手动模式/);
});
