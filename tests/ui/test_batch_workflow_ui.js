#!/usr/bin/env node
'use strict';

const fs = require('fs');
const path = require('path');

const html = fs.readFileSync(path.join(__dirname, '../../app/web/index.html'), 'utf8');
const requiredIds = [
  'registerWorkflowDialog', 'registerWorkflowCount', 'registerThenWrite',
  'registerThenVerify', 'registerThenEject', 'registerWorkflowPreview',
  'registerWorkflowCancel', 'registerWorkflowConfirm',
];
for (const id of requiredIds) {
  if (!html.includes(`id="${id}"`)) throw new Error(`missing workflow control: ${id}`);
}
for (const id of ['registerThenWrite', 'registerThenVerify', 'registerThenEject']) {
  const input = html.match(new RegExp(`<input id="${id}"[^>]*>`))?.[0] || '';
  if (!input || /\schecked(?:\s|=|>)/.test(input)) {
    throw new Error(`${id} must be present and unchecked by default`);
  }
}
if (!html.includes("postJSON(onlyRegister?'/api/staging/register-batch':'/api/staging/register-workflow'")) {
  throw new Error('pure registration must use its independent endpoint and preserve followup workflow requests');
}
if (!html.includes('磁带空间不足已记录，将在队列结束后汇报')) {
  throw new Error('active workflow does not defer the capacity error in the UI');
}
if (!html.includes('页面刷新或关闭后，服务端队列仍会继续')) {
  throw new Error('workflow persistence is not explained to the user');
}

const scripts = [...html.matchAll(/<script(?:[^>]*)>([\s\S]*?)<\/script>/g)];
new Function(scripts.at(-1)[1]);
console.log('batch workflow UI static tests passed');

// Execute the same fallback used by the real dialog. A rejected data review
// can offer release-only review, but only the dialog's later confirmation mutates.
const assert = require('assert/strict');
const vm = require('vm');
const reviewHelper = html.match(/async function requestManualReviewPreflight\(blocked\)\{[\s\S]*?\n\}/)?.[0];
assert.ok(reviewHelper, 'manual review request helper missing');
(async () => {
  const requests = [];
  const sandbox = {postJSON: async (url, body) => {
    requests.push({url, body});
    if (!body.release_only) throw new Error('hardware error is not capacity exhaustion');
    return {preflight: {resolution: 'release-failed-task'}};
  }};
  vm.createContext(sandbox);
  vm.runInContext(reviewHelper, sandbox);
  const result = await sandbox.requestManualReviewPreflight({kind:'archive',job:{job_id:'failed-job'}});
  assert.equal(result.preflight.resolution, 'release-failed-task');
  assert.equal(requests.length, 2);
  assert.equal(requests[1].body.release_only, true);
  assert.ok(requests.every(x=>x.url==='/api/tasks/manual-review-preflight'));
  requests.length = 0;
  await assert.rejects(sandbox.requestManualReviewPreflight({kind:'batch',job:{job_id:'queue'}}));
  assert.equal(requests.length, 1, 'batch must not inherit archive-only release authority');
  console.log('manual review UI fallback tests passed');
})().catch(error=>{console.error(error);process.exitCode=1});
