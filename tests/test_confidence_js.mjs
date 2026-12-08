// The research confidence value must never be shown as a bare number.
//
// A number printed next to "置信度" reads as a probability, but none of the
// three values the product produces is calibrated: a deterministic fixed score,
// a model's own uncalibrated claim, or the adapter's default when the model
// said nothing.  These checks execute the real module and assert that the three
// remain distinguishable and that an undeclared source is admitted rather than
// being presented as one of them.

import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(
  new URL('../src/aq_next/static/js/confidence.js', import.meta.url),
  'utf8',
);
const context = { console };
vm.createContext(context);
vm.runInContext(
  `${source.replace(/^export\s+/gm, '')}
globalThis.describeConfidence = describeConfidence;
globalThis.CONFIDENCE_SOURCE_LABELS = CONFIDENCE_SOURCE_LABELS;`,
  context,
);
const describe = context.describeConfidence;
const labels = context.CONFIDENCE_SOURCE_LABELS;

const SOURCES = ['DETERMINISTIC_FIXED_SCORE', 'MODEL_DECLARED', 'ADAPTER_DEFAULT'];

// 1) Every source the producers emit has its own label.
for (const name of SOURCES) {
  assert.ok(labels[name], `${name} must have a label`);
}

// 2) The same number must read differently for each source, so a reader cannot
//    mistake one origin for another.
const rendered = SOURCES.map((name) => describe('0.78', name));
assert.equal(new Set(rendered).size, SOURCES.length, `labels must be distinct: ${rendered.join(' | ')}`);

// 3) The number itself is preserved and carries its label.
for (const name of SOURCES) {
  assert.ok(describe('0.78', name).startsWith('0.78（'), `value must lead the description for ${name}`);
}

// 4) No label may assert calibration or a measured frequency.
for (const name of SOURCES) {
  const label = labels[name];
  for (const forbidden of ['校准概率', '准确率', '胜率']) {
    if (name === 'DETERMINISTIC_FIXED_SCORE') continue; // states it is *not* calibrated
    assert.ok(!label.includes(forbidden), `${name} must not claim ${forbidden}: ${label}`);
  }
  assert.ok(label.length > 0);
}
assert.ok(labels.DETERMINISTIC_FIXED_SCORE.includes('非校准概率'));

// 5) An unknown or missing source is admitted, not silently treated as one of
//    the known ones.
for (const missing of [undefined, null, '', 'SOMETHING_ELSE']) {
  const text = describe('0.78', missing);
  assert.ok(text.includes(labels.UNSPECIFIED), `undeclared source must be named: ${text}`);
  assert.ok(!SOURCES.some((name) => text.includes(labels[name])), `undeclared source must not borrow a label: ${text}`);
}

// 6) An absent value is reported as absent rather than as a number.
for (const absent of [undefined, null, '']) {
  assert.equal(describe(absent, 'MODEL_DECLARED'), '未提供');
}
assert.equal(describe(0, 'MODEL_DECLARED').startsWith('0（'), true, 'a real zero must still render');

console.log('confidence source labelling checks passed');
