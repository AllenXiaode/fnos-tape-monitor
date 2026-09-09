#!/usr/bin/env node
'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, 'index.html'), 'utf8');
const scripts = [...html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g)];
for (const [, script] of scripts) new vm.Script(script);

function definition(name) {
  const marker = `function ${name}(`;
  const start = html.indexOf(marker);
  assert(start >= 0, `missing ${name}`);
  for (let end = html.indexOf('}', start); end >= 0; end = html.indexOf('}', end + 1)) {
    const source = html.slice(start, end + 1);
    try { new vm.Script(`(${source})`); } catch { continue; }
    return source;
  }
  throw new Error(`unterminated ${name}`);
}

const ids = [
  'verifyReadProgress', 'verifyCurrentProgress', 'verifyTotalProgress',
  'verifyReadTrack', 'verifyReadBar', 'verifyReadPercent', 'verifyReadBytes',
  'verifyReadFile', 'verifyTotalTrack', 'verifyTotalBar', 'verifyTotalPercent',
  'verifyTotalBytes', 'verifyTotalFiles',
];
const nodes = new Map(ids.map(id => {
  assert.equal(html.split(`id="${id}"`).length - 1, 1, `exactly one ${id}`);
  return [id, { hidden: true, style: {}, textContent: '', attributes: {},
    setAttribute(key, value) { this.attributes[key] = value; } }];
}));
const context = vm.createContext({ $: id => {
  assert(nodes.has(id), `unexpected DOM node ${id}`);
  return nodes.get(id);
} });
const archiveSelector = html.match(/^const archiveReadbackActive=.*$/m)[0];
const jobActive = html.match(/(?:const jobActive=.*$|function jobActive\([^\n]+)/m)[0];
vm.runInContext([
  'const latestStaging={};', jobActive, archiveSelector, definition('bytes'), definition('perFileReadbackProgress'),
  definition('activeReadbackProgress'), definition('getVerifyTotalProgress'),
  definition('updateVerifyReadProgress'),
].join('\n'), context);

const base = {
  status: 'running', phase: 'reading', readback_io_mode: 'o_direct',
  processed_bytes: 400, current_bytes: 150, current_size: 300, total_bytes: 1000,
  total_files: 3, completed_files: 1, passed_files: 1, failed_files: 0,
  current_index: 2, tape_path: 'Archive/test.mkv',
};
function progress(patch = {}) { return context.getVerifyTotalProgress({ ...base, ...patch }); }
function render(patch = {}, label) {
  context.updateVerifyReadProgress({ ...base, ...patch }, label);
  return id => nodes.get(id);
}
assert.equal(progress().done, 550);
assert(Math.abs(progress().percent - 55) < 1e-10);
assert.equal(progress({ phase: 'item-completed', processed_bytes: 700, current_bytes: 300 }).done, 700, 'do not count settled file twice');
assert.equal(progress({ phase: 'reading', processed_bytes: 700, current_bytes: 0 }).done, 700, 'no progress jump at file boundary');
assert.equal(progress({ phase: 'waiting-for-operation-lock', status: 'queued', processed_bytes: 0, current_bytes: 0 }).percent, 0);
assert.equal(progress({ current_bytes: 900 }).done, 700, 'cap current contribution to file size');
assert.equal(progress({ processed_bytes: 999, current_bytes: 300 }).percent, 100);
assert.equal(progress({ total_bytes: 0 }).visible, false);
assert.equal(progress({ total_bytes: 'bad' }).visible, false);
assert.equal(progress({ processed_bytes: Infinity, current_bytes: 'bad' }).done, 0);
assert.equal(progress({ processed_bytes: -100, current_bytes: -20 }).done, 0);
assert.equal(progress({ phase: 'auto-verifying', processed_bytes: 1000, current_size: 0 }).visible, false, 'archive written bytes are not verified bytes');
assert.equal(progress({ phase: 'pending-auto-verify' }).visible, false);
assert.equal(progress({ status: 'passed', phase: 'completed', processed_bytes: 1000, current_bytes: 300 }).done, 1000);
assert.equal(progress({ status: 'failed', phase: 'completed', processed_bytes: 500, current_bytes: 300 }).done, 500, 'do not claim failed queue reached 100%');
assert.equal(progress({ total_bytes: 300, processed_bytes: 0, total_files: 1, completed_files: 0 }).percent, 50);
assert.equal(progress({ total_bytes: '1000', processed_bytes: '400', current_bytes: '150', current_size: '300' }).done, 550);

let node = render({}, '当前测试文件 · 2/3');
assert.equal(node('verifyReadProgress').hidden, false);
assert.equal(node('verifyTotalProgress').hidden, false);
assert.equal(node('verifyCurrentProgress').hidden, false);
assert.equal(node('verifyTotalPercent').textContent, '55.0%');
assert.equal(node('verifyReadPercent').textContent, '50.0%');
assert.equal(node('verifyTotalTrack').attributes['aria-valuenow'], '55.0');
assert.equal(node('verifyTotalBytes').textContent, '550 B / 1000 B');
assert.equal(node('verifyTotalFiles').textContent, '已完成 1/3 个文件 · 通过 1');
assert.equal(node('verifyReadFile').textContent, '当前测试文件 · 2/3');
node = render({ phase: 'item-completed', processed_bytes: 700, current_bytes: 300, completed_files: 2, failed_files: 1 });
assert.equal(node('verifyTotalPercent').textContent, '70.0%');
assert.equal(node('verifyTotalFiles').textContent, '已完成 2/3 个文件 · 通过 1 · 失败 1');
node = render({ status: 'queued', phase: 'waiting-for-operation-lock', current_size: 0, processed_bytes: 0, current_bytes: 0 });
assert.equal(node('verifyCurrentProgress').hidden, true);
assert.equal(node('verifyTotalProgress').hidden, false, 'queue total survives unavailable current file');
assert.equal(node('verifyTotalPercent').textContent, '0.0%');
node = render({ status: 'passed', phase: 'completed' });
assert.equal(node('verifyReadProgress').hidden, true, 'terminal task follows existing progress visibility');
context.updateVerifyReadProgress();
assert.equal(node('verifyReadProgress').hidden, true);

const parent = { ...base, phase: 'auto-verifying', processed_bytes: 1000, current_size: 0 };
assert.equal(context.activeReadbackProgress(parent, base).job, base, 'active child supplies total rather than archive parent');
context.updateVerifyReadProgress(context.activeReadbackProgress(parent, {}).job);
assert.equal(node('verifyTotalProgress').hidden, true);
assert.equal(html.split('updateVerifyReadProgress(readback.job,readback.label)').length - 1, 2, 'retain both existing snapshot update paths');
console.log('verify progress UI: calculation, boundaries, DOM, accessibility, selection and syntax checks passed');

if (process.argv[2]) {
  const live = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const selected = context.activeReadbackProgress(live.archive_job || {}, live.verify_job || {});
  context.updateVerifyReadProgress(selected.job, selected.label);
  console.log('live snapshot render:', JSON.stringify({
    total: node('verifyTotalPercent').textContent,
    bytes: node('verifyTotalBytes').textContent,
    files: node('verifyTotalFiles').textContent,
    current: node('verifyReadPercent').textContent,
    visible: !node('verifyTotalProgress').hidden,
  }));
  assert.equal(node('verifyTotalProgress').hidden, false);
}
