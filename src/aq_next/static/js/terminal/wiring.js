import { optimizationActions } from '../views/optimization.js';
// Delegated action dispatcher for the single-page terminal.
//
// Views render declarative buttons carrying data-act, so no view needs to own
// a DOM listener or hold a reference to another view.  This module is the one
// place that maps an action name to its handler, which keeps the write surface
// auditable: every action the terminal can perform is listed here.

import { notice } from '../components.js';
import { homeActions, homeConversationActions } from '../views/home.js';
import { localSandboxActions } from '../views/local-sandbox.js';
import { setupActions } from '../views/setup.js';
import { ledgerActions } from '../views/ledger.js';
import { strategyActions } from '../views/strategy.js';
import { teamActions } from '../views/team.js';
import { submitCloseBatch } from './close-batch.js';
import { archiveActions, bindArchiveSelections } from '../research-archives.js';
import { getState, subscribe } from './store.js';

// Action name -> handler(root, trigger).  Actions already performed by the
// shell itself (nav / refresh) are deliberately absent: the shell intercepts
// them before this dispatcher sees them.
const ACTIONS = {
  ...archiveActions,
  ...optimizationActions,
  ...localSandboxActions,
  initialize: setupActions.initialize,
  configure: setupActions.configure,
  assemble: setupActions.assemble,

  'prepare-app': homeActions['prepare-app'],
  'open-app': homeActions['open-app'],
  'bind-policy': homeActions['bind-policy'],
  'start-app': homeActions['start-app'],
  'research-now': homeActions['research-now'],
  'home-load-optimization-recommendation': homeConversationActions['load-optimization-recommendation'],
  pause: homeActions.pause,
  resume: homeActions.resume,
  stop: homeActions.stop,
  'emergency-stop': homeActions['emergency-stop'],
  'release-emergency-stop': homeActions['release-emergency-stop'],
  'credit-pause': homeActions['credit-pause'],
  'credit-stop': homeActions['credit-stop'],

  'submit-order': ledgerActions['submit-order'],
  'cancel-order': ledgerActions['cancel-order'],
  'close-available': submitCloseBatch,

  'save-strategy': strategyActions['save-strategy'],
  'load-strategy': strategyActions['load-strategy'],
  'clear-strategy': strategyActions['clear-strategy'],
  'submit-research': teamActions['submit-research'],
};

// Ordinary commands remain serialized per account. An outstanding model or
// archive request must not prevent a user from stopping risk or managing an
// existing order; the original server owners still decide every action.
const BACKGROUND_EXPORT_ACTIONS = new Set(['archive-export', 'archive-export-cancel']);
const INTERVENTION_ACTIONS = new Set([
  'pause', 'stop', 'emergency-stop', 'credit-pause', 'credit-stop',
  'cancel-order', 'close-available',
]);
const commandLocks = new Map();
const activeDispatches = new Set();
const triggerOwners = new WeakMap();
let actionScope = null;
let actionEpoch = 0;

function actionAccount(state) {
  const setup = state?.account_setup?.account?.account_id;
  const ledger = state?.runtime?.ledger?.account_id;
  const a = typeof setup === 'string' && setup ? setup : null;
  const b = typeof ledger === 'string' && ledger ? ledger : null;
  return a && b && a !== b ? null : a || b;
}

function observeActionScope(state) {
  const next = actionAccount(state);
  if (next === actionScope) return;
  actionScope = next;
  actionEpoch += 1;
  // A former account's pending request still keeps its own command lock, but
  // its old button must not lock a newly rendered account's controls.
  for (const entry of activeDispatches) {
    if (triggerOwners.get(entry.trigger) !== entry) continue;
    triggerOwners.delete(entry.trigger);
    if (entry.trigger.isConnected) {
      entry.trigger.disabled = false;
      entry.trigger.textContent = entry.original;
    }
  }
}
subscribe(observeActionScope);

function actionStillCurrent(entry) {
  observeActionScope(getState());
  return entry.scope === actionScope && entry.epoch === actionEpoch;
}

async function dispatch(root, trigger) {
  const name = trigger.getAttribute('data-act');
  const handler = ACTIONS[name];
  if (!handler) return;

  // Archive exports own their asynchronous job lock. Waiting for that job
  // must leave cancellation and account controls available.
  observeActionScope(getState());
  const usesCommandLock = !BACKGROUND_EXPORT_ACTIONS.has(name);
  const intervention = INTERVENTION_ACTIONS.has(name);
  const lane = intervention ? `INTERVENTION:${name}` : 'ORDINARY';
  const lockKey = JSON.stringify([actionScope, lane]);
  const interventionPending = usesCommandLock && !intervention
    && [...commandLocks.values()].some(entry => entry.scope === actionScope && entry.intervention);
  if (trigger.disabled || (usesCommandLock && (commandLocks.has(lockKey) || interventionPending))) return;
  const entry = {trigger, original:trigger.textContent, scope:actionScope, epoch:actionEpoch, intervention};
  if (usesCommandLock) commandLocks.set(lockKey, entry);
  activeDispatches.add(entry);
  triggerOwners.set(trigger, entry);
  trigger.disabled = true;

  try {
    trigger.textContent = '处理中…';
    await handler(root, trigger);
  } catch (error) {
    // A late error belongs to the account and UI epoch that initiated it.
    if (actionStillCurrent(entry) && !error?.reported) {
      notice('操作未完成', String(error?.message || error));
    }
  } finally {
    if (usesCommandLock && commandLocks.get(lockKey) === entry) commandLocks.delete(lockKey);
    activeDispatches.delete(entry);
    // A new account may reuse a connected control; only its current owner may
    // release it. The captured command remains locked until it actually ends.
    if (triggerOwners.get(trigger) === entry) {
      triggerOwners.delete(trigger);
      if (trigger.isConnected) {
        trigger.disabled = false;
        trigger.textContent = entry.original;
      }
    }
  }
}

export function bindActions(root) {
  bindArchiveSelections(root);
  root.addEventListener('click', (event) => {
    const trigger = event.target.closest('[data-act]');
    if (!trigger || !root.contains(trigger)) return;
    const name = trigger.getAttribute('data-act');
    if (!ACTIONS[name]) return; // nav / refresh belong to the shell
    event.preventDefault();
    dispatch(root, trigger);
  });
}
