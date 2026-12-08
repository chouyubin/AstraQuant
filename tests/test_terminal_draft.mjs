import assert from 'node:assert/strict';
import { captureDraft, restoreDraft } from '../src/aq_next/static/js/terminal/draft.js';

function input(id, value) {
  return {
    id, value, checked: false, selectionStart: 1, selectionEnd: 3, focused: false,
    focus() { this.focused = true; },
    setSelectionRange(start, end) { this.selectionStart = start; this.selectionEnd = end; },
  };
}
function rootOf(elements) {
  return {
    querySelectorAll() { return [...elements.values()]; },
    querySelector(selector) { return elements.get(selector.slice(1)); },
  };
}

const originalSymbols = input('config-symbols', '600000.SH,000001.SZ');
const originalTimes = input('config-run-times', '');
const original = new Map([[originalSymbols.id, originalSymbols], [originalTimes.id, originalTimes]]);
const draft = captureDraft(rootOf(original), { activeElement: originalSymbols });

const rebuiltSymbols = input('config-symbols', '600000.SH');
const rebuiltTimes = input('config-run-times', '14:05:44');
const rebuilt = new Map([[rebuiltSymbols.id, rebuiltSymbols], [rebuiltTimes.id, rebuiltTimes]]);
restoreDraft(rootOf(rebuilt), draft, (id) => id);

assert.equal(rebuiltSymbols.value, '600000.SH,000001.SZ', 'poll repaint preserves edited symbols');
assert.equal(rebuiltTimes.value, '', 'poll repaint preserves intentional blank default schedule');
assert.equal(rebuiltSymbols.focused, true, 'poll repaint restores editing focus');
assert.deepEqual([rebuiltSymbols.selectionStart, rebuiltSymbols.selectionEnd], [1, 3]);

const quantity = input('t-order-quantity', '100');
quantity.selectionStart = 0;
quantity.selectionEnd = 3;
const blankPrice = input('t-order-limit', '');
const orderBeforeTyping = captureDraft(rootOf(new Map([[quantity.id, quantity], [blankPrice.id, blankPrice]])), { activeElement: quantity });
const repaintedQuantity = input('t-order-quantity', '100');
const repaintedPrice = input('t-order-limit', '10.25');
const repaintedOrder = new Map([[repaintedQuantity.id, repaintedQuantity], [repaintedPrice.id, repaintedPrice]]);
restoreDraft(rootOf(repaintedOrder), orderBeforeTyping, (id) => id);
assert.equal(repaintedQuantity.value, '100', 'poll repaint preserves the quantity selected for replacement');
assert.equal(repaintedQuantity.focused, true, 'poll repaint restores the quantity editor focus');
assert.deepEqual([repaintedQuantity.selectionStart, repaintedQuantity.selectionEnd], [0, 3], 'poll repaint restores Ctrl+A selection on a numeric text input');

// The operator replaces the selected 100 with 0, then the next poll rebuilds
// the ticket. The exact draft and collapsed caret must survive that repaint.
repaintedQuantity.value = '0';
repaintedQuantity.selectionStart = 1;
repaintedQuantity.selectionEnd = 1;
const orderDraft = captureDraft(rootOf(repaintedOrder), { activeElement: repaintedQuantity });
const nextRepaintQuantity = input('t-order-quantity', '100');
const nextRepaintPrice = input('t-order-limit', '10.25');
const nextRepaintOrder = new Map([[nextRepaintQuantity.id, nextRepaintQuantity], [nextRepaintPrice.id, nextRepaintPrice]]);
restoreDraft(rootOf(nextRepaintOrder), orderDraft, (id) => id);
assert.equal(nextRepaintQuantity.value, '0', 'poll repaint preserves the operator\'s exact in-progress quantity');
assert.equal(nextRepaintQuantity.focused, true, 'poll repaint restores the quantity editor focus');
assert.deepEqual([nextRepaintQuantity.selectionStart, nextRepaintQuantity.selectionEnd], [1, 1], 'poll repaint restores the post-entry caret');
assert.equal(nextRepaintPrice.value, '', 'poll repaint preserves an intentionally blank limit price');

const stageChanged = new Map([[rebuiltTimes.id, rebuiltTimes]]);
restoreDraft(rootOf(stageChanged), draft, (id) => id);
assert.equal(stageChanged.has('config-symbols'), false, 'a form removed by a successful write is not recreated');

// Same-account repaint keeps edits, but a newly loaded recommendation or
// another account/configuration must never inherit an earlier confirmation.
function scopedInput(id, value, scope) {
  const element=input(id,value);
  element.closest=()=>({getAttribute:()=>scope});
  return element;
}
const confirmation=scopedInput('opt-confirm','on','account-a:config-1:1');
confirmation.checked=true;
const scopedDraft=captureDraft(rootOf(new Map([[confirmation.id,confirmation]])),{activeElement:confirmation});
for (const scope of ['account-a:config-1:1','account-b:config-1:1','account-a:config-2:1','account-a:config-1:2']) {
  const restored=scopedInput('opt-confirm','on',scope);
  restoreDraft(rootOf(new Map([[restored.id,restored]])),scopedDraft,id=>id);
  assert.equal(restored.checked,scope==='account-a:config-1:1',`confirmation scope: ${scope}`);
  assert.equal(restored.focused,scope==='account-a:config-1:1',`focus scope: ${scope}`);
}

// Leaving the preview for Data Sources keeps the form draft in the original
// page. Returning through the preview's edit action moves focus to its source
// selector after the view repaint, but only in the same draft scope.
const sourceSelector = scopedInput('config-data-binding-id', 'AKSHARE', 'daily-setup-7');
const editButton = {
  getAttribute(name) { return name === 'data-draft-focus-target' ? 'config-data-binding-id' : null; },
  closest() { return { getAttribute: () => 'daily-setup-7' }; },
};
const sourceRoot = rootOf(new Map([[sourceSelector.id, sourceSelector]]));
const returningDraft = captureDraft(sourceRoot, { activeElement: editButton });
const rebuiltSource = scopedInput('config-data-binding-id', 'EFINANCE', 'daily-setup-7');
restoreDraft(rootOf(new Map([[rebuiltSource.id, rebuiltSource]])), returningDraft, id => id);
assert.equal(rebuiltSource.value, 'AKSHARE', 'returning to choices preserves the selected source draft');
assert.equal(rebuiltSource.focused, true, 'edit return focuses the source selector');

const changedScopeSource = scopedInput('config-data-binding-id', 'EFINANCE', 'daily-setup-8');
restoreDraft(rootOf(new Map([[changedScopeSource.id, changedScopeSource]])), returningDraft, id => id);
assert.equal(changedScopeSource.value, 'EFINANCE', 'a different draft scope is not overwritten');
assert.equal(changedScopeSource.focused, false, 'focus does not cross a changed draft scope');

const settingsReturn = {
  getAttribute(name) {
    if (name === 'data-draft-focus-target') return 'config-data-binding-id';
    if (name === 'data-draft-focus-unscoped') return 'true';
    return null;
  },
  closest() { return { getAttribute: () => 'daily-setup-7' }; },
};
const settingsReturnDraft = captureDraft(sourceRoot, { activeElement: settingsReturn });
const refreshedSource = scopedInput('config-data-binding-id', 'EFINANCE', 'daily-setup-8');
restoreDraft(rootOf(new Map([[refreshedSource.id, refreshedSource]])), settingsReturnDraft, id => id);
assert.equal(refreshedSource.value, 'EFINANCE', 'source refresh does not overwrite a changed-scope draft');
assert.equal(refreshedSource.focused, true,
  'same-document Data Sources return restores focus despite the refreshed source scope');
console.log('terminal draft preservation and account/configuration/recommendation isolation passed');
