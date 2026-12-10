'use strict';

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { createHash, randomUUID } = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

function command(binary, args, options = {}) {
  const result = spawnSync(binary, args, { encoding: 'utf8', timeout: 20000, ...options });
  if (result.status !== 0) {
    throw new Error(`${binary} ${args[0]} failed: ${result.error || result.status}\n${result.stdout}\n${result.stderr}`);
  }
  return result.stdout;
}

function queueState(domainId, taskList) {
  const pk = 'matching#' + createHash('sha256')
    .update(Buffer.from(domainId.replaceAll('-', ''), 'hex'))
    .update(Buffer.alloc(4))
    .update(taskList)
    .digest('hex');
  const dynamo = (operation, args) => JSON.parse(command('aws', [
    'dynamodb', operation, '--endpoint-url', process.env.AWS_ENDPOINT_URL_DYNAMODB,
    '--table-name', process.env.CADENCE_MATCHING_DYNAMODB_TABLE, '--output', 'json', ...args,
  ]) || '{}');
  const get = (pk, sk) => dynamo('get-item', [
    '--consistent-read', '--key', JSON.stringify({ pk: { S: pk }, sk: { S: sk } }),
  ])?.Item;
  const result = dynamo('query', [
    '--consistent-read', '--key-condition-expression', 'pk = :pk AND begins_with(sk, :task)',
    '--expression-attribute-values', JSON.stringify({ ':pk': { S: pk }, ':task': { S: 'task#' } }),
  ]);
  return {
    range: Number(get(pk, 'list')?.range_id?.N || 0),
    taskIds: result.Items.filter(row => get('matching-stages', row.stage.S)?.phase.S === 'committed')
      .map(row => row.task_id.N),
  };
}

async function waitUntil(read, accept, label, seconds = 30) {
  const deadline = Date.now() + seconds * 1000;
  let state;
  do {
    state = read();
    if (accept(state)) return state;
    await new Promise(resolve => setTimeout(resolve, 500));
  } while (Date.now() < deadline);
  throw new Error(`${label} timed out: ${JSON.stringify(state)}`);
}

async function runDynamoRestart({ call, domain, domainId, frontendPeer, work, stopRust, restartRust }) {
  const workflowId = 'dynamo-restart-' + randomUUID();
  const taskList = workflowId;
  const started = await call('WorkflowAPI', 'StartWorkflowExecution', {
    domain, workflowId, workflowType: { name: 'main.EchoWorkflow' },
    taskList: { name: taskList }, requestId: randomUUID(),
    executionStartToCloseTimeout: { seconds: '300' }, taskStartToCloseTimeout: { seconds: '10' },
    input: { data: Buffer.from('"restart-proof"\n') },
  });
  const state = () => queueState(domainId, taskList);
  const queued = await waitUntil(state, row => row.range > 0 && row.taskIds.length === 1, 'durable first decision task', 60);
  const stopped = await stopRust();
  assert.equal(stopped.signal, 'SIGKILL');
  command('docker', ['restart', process.env.CADENCE_MATCHING_DYNAMODB_CONTAINER]);
  await waitUntil(() => spawnSync('curl', ['--silent', '--max-time', '2', process.env.AWS_ENDPOINT_URL_DYNAMODB]).status,
    status => status === 0, 'DynamoDB Local restart');
  const recovered = state();
  assert.deepEqual(recovered, queued);
  await restartRust();
  const sdk = command(process.env.CADENCE_MATCHING_DYNAMODB_SDK, [], {
    timeout: 120000,
    env: {
      ...process.env,
      CADENCE_TCHANNEL_PEER: frontendPeer,
      CADENCE_MIXED_MATCHING_DOMAIN: domain,
      CADENCE_MIXED_RESTART_WORKFLOW_ID: workflowId,
      CADENCE_MIXED_RESTART_TASK_LIST: taskList,
    },
  });
  fs.writeFileSync(path.join(work, 'go-sdk.log'), sdk);
  assert.match(sdk, /Existing Go SDK resumed and completed the pre-restart workflow\/activity/);
  const acknowledged = await waitUntil(state, row => row.range > queued.range && row.taskIds.length === 0,
    'new lease and acknowledged decision queue', 60);
  const response = await call('WorkflowAPI', 'GetWorkflowExecutionHistory', {
    domain, workflowExecution: { workflowId, runId: started.runId },
  });
  const completed = response.history.events.filter(event => event.workflowExecutionCompletedEventAttributes);
  assert.equal(completed.length, 1);
  const evidence = { workflowId, runId: started.runId, taskList, queued, recovered, stopped, acknowledged,
    workflowCompletionEvents: completed.length };
  fs.writeFileSync(path.join(work, 'dynamodb-matching-restart.json'), JSON.stringify(evidence, null, 2) + '\n');
  console.log(JSON.stringify({ dynamodbMatchingSdkRestart: evidence }));
}

module.exports = { runDynamoRestart };
