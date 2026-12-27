// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const { test } = require('node:test');

function workflow(name) {
  return JSON.parse(execFileSync('python3', [
    '-c', 'import json, sys, yaml; print(json.dumps(yaml.safe_load(sys.stdin)))',
  ], {
    input: readFileSync(path.join(__dirname, '../../workflows', name)),
    encoding: 'utf8',
  }));
}

const bridgeWorkflow = workflow('fork_ci_status.yml');
const ciWorkflow = workflow('ci.yml');

test('fork bridge delegates to pinned upstream fork-ci action with matching schedule', () => {
  const step = bridgeWorkflow.jobs.bridge.steps[0];
  assert.match(step.uses, /^apache\/infrastructure-actions\/fork-ci@[0-9a-f]{40}$/);
  assert.equal(step.with.workflow, 'ci.yml');
  assert.equal(step.with['check-name'], 'CI (fork)');
  assert.equal(step.with['base-branches'], 'main');
  assert.equal(step.with['sweep-minutes'], '15');
  // PyYAML parses the YAML 1.1 `on` key as boolean true.
  assert.equal(bridgeWorkflow.true.schedule[0].cron, '7,22,37,52 * * * *');
});

function group(github) {
  return ciWorkflow.concurrency.group.replace(/\$\{\{\s*(.*?)\s*\}\}/g,
    (_, expression) => new Function('github', 'return (' + expression + ');')(github));
}
const forkPush = {
  // GitHub expressions resolve absent properties to an empty string.
  repository: 'contributor/arrow-rs', event_name: 'push', event: { pull_request: { number: '' } },
  ref: 'refs/heads/feature', sha: 'first', workflow: 'CI',
};
test('successive fork pushes share a cancellation group, separate branches do not', () => {
  assert.equal(ciWorkflow.concurrency['cancel-in-progress'], true);
  assert.equal(group(forkPush), group({ ...forkPush, sha: 'second' }));
  assert.notEqual(group(forkPush), group({ ...forkPush, ref: 'refs/heads/other' }));
});
test('fork push and manual runs replace each other on the same branch', () => {
  const manual = { ...forkPush, event_name: 'workflow_dispatch' };
  assert.equal(group(forkPush), group(manual));
  assert.equal(group({ ...forkPush, sha: 'second' }), group(manual));
  assert.notEqual(group(forkPush), group({ ...manual, ref: 'refs/heads/other' }));
  assert.notEqual(group(forkPush), group({ ...manual, event_name: 'pull_request',
    event: { pull_request: { number: 1 } } }));
});
test('upstream main and merge queue runs remain separate per commit', () => {
  for (const event_name of ['push', 'merge_group']) {
    const upstream = { ...forkPush, repository: 'apache/arrow-rs', event_name };
    assert.notEqual(group(upstream), group({ ...upstream, sha: 'second' }));
  }
  const upstream = { ...forkPush, repository: 'apache/arrow-rs' };
  for (const event_name of ['workflow_dispatch', 'merge_group']) {
    assert.notEqual(group(upstream), group({ ...upstream, event_name }));
  }
});
test('same-named branches from different fork PRs cannot cancel each other', () => {
  const event = { pull_request: { number: 1 } };
  const context = { ...forkPush, repository: 'apache/arrow-rs', event_name: 'pull_request', event };
  assert.notEqual(group(context), group({ ...context, event: { pull_request: { number: 2 } } }));
});
