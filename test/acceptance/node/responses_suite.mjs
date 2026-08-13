import assert from 'node:assert/strict';
import OpenAI, { AuthenticationError, NotFoundError, APIUserAbortError } from 'openai';

// The harness hands this suite exactly two facts about the server it just
// booted: where it listens and which bearer it accepts. Anything else this
// suite needs (which fake models are registered, what each one scripts) is
// read from internal/fakeupstream's own fixtures, restated here as literal
// expected values rather than imported, since a real client has no import
// path into this server's own internals either.
function requiredEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set; this suite must be run through the acceptance harness`);
  }
  return value;
}

const BASE_URL = requiredEnv('SRS_BASE_URL').replace(/\/+$/, '') + '/v1';
const API_KEY = requiredEnv('SRS_API_KEY');

const MODEL_TEXT = 'fake-text';
const MODEL_REASONING = 'fake-reasoning';
const MODEL_TOOLS = 'fake-tools';
const MODEL_TRUNCATE = 'fake-truncate';

const TOOL_DEFINITION = {
  type: 'function',
  name: 'get_weather',
  description: 'look up the weather for a city',
  parameters: {
    type: 'object',
    properties: { city: { type: 'string' } },
    required: ['city'],
  },
  strict: false,
};

// maxRetries: 0 for the same reason the sibling Python suite pins it - a
// retried request would still eventually land on the same deterministic
// fixture, but its backoff sleep is exactly the incidental timing this
// suite must not depend on to pass. timeout is milliseconds here, not
// seconds: the Node SDK's own option, unlike Python's, is spelled that way.
function makeClient(overrides = {}) {
  return new OpenAI({
    apiKey: API_KEY,
    baseURL: BASE_URL,
    maxRetries: 0,
    timeout: 30000,
    ...overrides,
  });
}

// A hand-rolled runner has no framework-level guarantee that a registered
// test actually asserted anything. SkipTest exists so a future test gated
// on an environment variable that happens to be unset here - the realistic
// way this suite would go quiet, far more likely than it registering zero
// tests - is caught and failed loudly by main() below rather than read as
// a clean pass. Nothing in this suite has a legitimate reason to throw it
// against a harness it controls end to end.
class SkipTest extends Error {}

const tests = [];
function test(name, fn) {
  tests.push({ name, fn });
}

test('non-streaming create and retrieve parse real values with never-null collections', async () => {
  const client = makeClient();
  const resp = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'say hello' }],
  });

  assert.strictEqual(resp.status, 'completed');
  assert.strictEqual(resp.output_text, 'Hello');
  assert.ok(resp.id.startsWith('resp_'), `id ${resp.id} does not start with resp_`);
  assert.ok(resp.id.length <= 64, `id ${resp.id} is longer than 64 characters`);

  const usage = resp.usage;
  assert.strictEqual(usage.input_tokens, 12);
  assert.strictEqual(usage.output_tokens, 4);
  assert.strictEqual(usage.total_tokens, 16);
  assert.strictEqual(usage.input_tokens_details.cached_tokens, 0);
  assert.strictEqual(usage.output_tokens_details.reasoning_tokens, 0);

  // The Node SDK's own generated types declare output and tools as plain,
  // non-optional arrays: a caller that iterates either with no null guard
  // would crash the moment one came back null. Array.isArray is what
  // actually proves that; a merely truthy check would also pass a stray
  // object.
  assert.ok(Array.isArray(resp.output), 'resp.output is not an array');
  assert.ok(Array.isArray(resp.tools), 'resp.tools is not an array');
  assert.strictEqual(resp.tools.length, 0);
  assert.strictEqual(resp.output.length, 1);

  const message = resp.output[0];
  assert.strictEqual(message.type, 'message');
  const part = message.content[0];
  assert.strictEqual(part.type, 'output_text');
  assert.strictEqual(part.text, 'Hello');
  assert.ok(Array.isArray(part.annotations), 'output_text part.annotations is not an array');
  assert.strictEqual(part.annotations.length, 0);

  // create()'s own object comes back over a POST response body; retrieve()
  // parses a GET one instead, a genuinely separate response the SDK builds
  // and unwraps on its own, with no wait of any kind between the two calls
  // to let a real client's own immediate follow-up stay immediate.
  const retrieved = await client.responses.retrieve(resp.id);
  assert.strictEqual(retrieved.id, resp.id);
  assert.strictEqual(retrieved.status, 'completed');
  assert.strictEqual(retrieved.output_text, 'Hello');
  assert.ok(Array.isArray(retrieved.output), 'retrieved.output is not an array');
  assert.strictEqual(retrieved.output.length, 1);
});

test('streaming iterator yields dense sequence numbers and a bare terminal response', async () => {
  const client = makeClient();
  const stream = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'stream please' }],
    stream: true,
  });

  const events = [];
  for await (const event of stream) {
    events.push(event);
  }

  assert.ok(events.length > 0, 'the stream yielded no events at all');
  assert.strictEqual(events[0].type, 'response.created');
  const final = events[events.length - 1];
  assert.strictEqual(final.type, 'response.completed');

  // sequence_number is a durable resume cursor, not merely a field that
  // happens to be present on every event: it must be dense and strictly
  // ascending across the whole stream this iterator hands back, not just
  // monotonic within one event family.
  const seqs = events.map((e) => e.sequence_number);
  const wantSeqs = events.map((_, i) => i + 1);
  assert.deepStrictEqual(seqs, wantSeqs);

  const deltas = events.filter((e) => e.type === 'response.output_text.delta');
  assert.strictEqual(
    deltas.length,
    1,
    `want exactly one output_text.delta; observed types: ${JSON.stringify(events.map((e) => e.type))}`,
  );
  assert.strictEqual(deltas[0].delta, 'Hello');

  assert.strictEqual(final.response.status, 'completed');
  assert.strictEqual(final.response.usage.total_tokens, 16);

  // client.responses.create({stream: true}) hands back the SDK's own raw
  // event iterator, not its higher-level accumulating stream() helper. The
  // output_text convenience getter the non-streaming test above reads is
  // computed by that helper, or by a separate non-streaming create or
  // retrieve call - never by this iterator - so a caller consuming events
  // directly cannot read it off the terminal event and has to reassemble
  // the text itself, the same way the delta assertion above already did.
  assert.strictEqual(final.response.output_text, undefined);
  assert.ok(
    !('output_text' in final.response),
    'final.response carries an output_text key the wire format never sends',
  );
});

test('streaming reasoning events carry a typed reasoning item with a summary array', async () => {
  const client = makeClient();
  const stream = await client.responses.create({
    model: MODEL_REASONING,
    input: [{ role: 'user', content: 'why is the sky blue' }],
    stream: true,
  });

  const events = [];
  for await (const event of stream) {
    events.push(event);
  }
  const types = events.map((e) => e.type);

  assert.strictEqual(events[0].type, 'response.created');
  assert.strictEqual(events[events.length - 1].type, 'response.completed');

  const summaryDeltas = events.filter((e) => e.type === 'response.reasoning_summary_text.delta');
  assert.strictEqual(summaryDeltas.length, 1, `observed types: ${JSON.stringify(types)}`);
  assert.strictEqual(summaryDeltas[0].delta, 'Considering the request before answering.');

  const textDeltas = events.filter((e) => e.type === 'response.reasoning_text.delta');
  assert.strictEqual(textDeltas.length, 1, `observed types: ${JSON.stringify(types)}`);
  assert.strictEqual(textDeltas[0].delta, 'Considering the request before answering.');

  const doneEvents = events.filter((e) => e.type === 'response.output_item.done');
  assert.strictEqual(doneEvents.length, 2, `observed types: ${JSON.stringify(types)}`);

  const reasoningItem = doneEvents[0].item;
  assert.strictEqual(reasoningItem.type, 'reasoning');
  assert.strictEqual(reasoningItem.status, 'completed');
  assert.ok(reasoningItem.id.startsWith('rs_'), reasoningItem.id);
  assert.ok(Array.isArray(reasoningItem.summary), 'reasoning item summary is not an array');
  assert.strictEqual(reasoningItem.summary.length, 1);
  assert.strictEqual(reasoningItem.summary[0].text, 'Considering the request before answering.');
  assert.strictEqual(reasoningItem.content[0].text, 'Considering the request before answering.');

  const messageItem = doneEvents[1].item;
  assert.strictEqual(messageItem.type, 'message');
  assert.strictEqual(messageItem.content[0].text, 'Here is the answer.');
});

test('a truncated upstream still ends the async iterator instead of throwing', async () => {
  const client = makeClient();
  const stream = await client.responses.create({
    model: MODEL_TRUNCATE,
    input: [{ role: 'user', content: 'go on' }],
    stream: true,
  });

  // No try/catch around this loop: the low-level Stream class throws an
  // APIError the instant a parsed event's own top-level "error" key is
  // truthy, and this server's terminal response.failed event nests its
  // error one layer down, inside "response", specifically so this does
  // not trip that check. If a later change flattened it, this for-await
  // loop is what would surface the throw, and swallowing it here would
  // hide exactly the regression this test exists to catch.
  const events = [];
  for await (const event of stream) {
    events.push(event);
  }

  assert.ok(events.length > 0, 'the stream yielded no events at all');
  const final = events[events.length - 1];
  assert.strictEqual(final.type, 'response.failed');
  assert.strictEqual(final.response.status, 'failed');
  assert.ok(final.response.error, 'the terminal response.failed event carries no error object');
  assert.strictEqual(final.response.error.code, 'server_error');
});

test('two-turn tool call loop threads the tool result through', async () => {
  const client = makeClient();

  const first = await client.responses.create({
    model: MODEL_TOOLS,
    input: [{ role: 'user', content: 'what is the weather in Paris?' }],
    tools: [TOOL_DEFINITION],
  });

  assert.strictEqual(first.status, 'completed');
  const calls = first.output.filter((item) => item.type === 'function_call');
  assert.strictEqual(calls.length, 1);
  const call = calls[0];
  assert.ok(call.id.startsWith('fc_'), call.id);
  assert.ok(call.id.length <= 64);
  assert.strictEqual(call.name, 'get_weather');
  assert.deepStrictEqual(JSON.parse(call.arguments), { city: 'Paris' });

  // A real client chains this follow-up the instant create() resolves,
  // with no wait of its own to learn the first turn actually landed;
  // sequencing this suite the same way is what makes it exercise that
  // path, not a version of it only an in-process test ever takes.
  const second = await client.responses.create({
    model: MODEL_TOOLS,
    previous_response_id: first.id,
    input: [
      {
        type: 'function_call_output',
        call_id: call.call_id,
        output: 'sunny and 22C',
      },
    ],
  });

  assert.strictEqual(second.status, 'completed');
  assert.strictEqual(second.previous_response_id, first.id);
  assert.strictEqual(second.output_text, 'It is sunny in Paris.');

  // The reply text above comes from a fixed fixture regardless of what
  // this turn sent, so it alone cannot prove the tool result was actually
  // threaded through; reading this turn's own stored input back out does.
  const page = await client.responses.inputItems.list(second.id);
  assert.strictEqual(page.data.length, 1);
  const outputItem = page.data[0];
  assert.strictEqual(outputItem.type, 'function_call_output');
  assert.strictEqual(outputItem.call_id, call.call_id);
  assert.strictEqual(outputItem.output, 'sunny and 22C');
});

test("typed errors expose the Node SDK's own status property, not status_code", async () => {
  const badClient = makeClient({ apiKey: 'not-the-real-token' });

  let authErr;
  try {
    await badClient.responses.create({
      model: MODEL_TEXT,
      input: [{ role: 'user', content: 'should never reach the model' }],
    });
  } catch (err) {
    authErr = err;
  }
  assert.ok(authErr, 'an invalid bearer did not throw at all');
  assert.ok(authErr instanceof AuthenticationError, `${authErr} is not an AuthenticationError`);
  // The sibling Python suite names this same property status_code; the
  // Node SDK names it status. A caller who ported an error check from one
  // SDK to the other reads undefined here, not a type error, so this is
  // checked by value, not merely by presence.
  assert.strictEqual(authErr.status, 401);
  assert.strictEqual(authErr.code, 'invalid_api_key');
  assert.strictEqual(authErr.type, 'authentication_error');

  const client = makeClient();
  const resp = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'delete me' }],
  });
  await client.responses.delete(resp.id);

  let notFoundErr;
  try {
    await client.responses.retrieve(resp.id);
  } catch (err) {
    notFoundErr = err;
  }
  assert.ok(notFoundErr, 'retrieving a deleted response did not throw at all');
  assert.ok(notFoundErr instanceof NotFoundError, `${notFoundErr} is not a NotFoundError`);
  assert.strictEqual(notFoundErr.status, 404);
  assert.strictEqual(notFoundErr.code, 'not_found');
});

test('a request field the SDK types do not declare still reaches a working turn', async () => {
  const client = makeClient();
  // chat_template_kwargs is a vendor extension this server forwards
  // opaquely to the chat.completions upstream; the OpenAI Node SDK's own
  // generated request types have no such property, and nothing casts
  // around that here - a .mjs file has no compiler in the loop to satisfy
  // in the first place. The point is that the SDK's request path performs
  // no schema validation of its own at runtime, so an integrator wiring
  // this server's own extensions through the official SDK is not fighting
  // it for a field the SDK simply does not know about.
  const resp = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'say hello' }],
    chat_template_kwargs: { enable_thinking: false },
  });

  assert.strictEqual(resp.status, 'completed');
  assert.strictEqual(resp.output_text, 'Hello');
});

test('aborting a stream mid-iteration ends it without surfacing an error', async () => {
  const client = makeClient();
  const stream = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'stream please' }],
    stream: true,
  });

  let count = 0;
  for await (const event of stream) {
    count++;
    if (count === 1) {
      // A real client cancels mid-flight because it already has what it
      // needed, not because a clock ran out; reacting to the first event
      // actually observed is the only trigger available that does not
      // depend on timing. Aborting the stream's own controller here - not
      // breaking out of the loop - is what exercises the low-level
      // Stream class's abort-while-reading path: an internal fetch
      // AbortError caught and treated as a normal end of iteration,
      // distinct from the separate path a plain `break` takes.
      stream.controller.abort();
    }
  }

  assert.ok(count >= 1, 'the loop never observed a single event before ending');
  assert.strictEqual(stream.controller.signal.aborted, true);
});

test('a request aborted before it is sent rejects with a typed abort error', async () => {
  const client = makeClient();
  const controller = new AbortController();
  // Aborted before create() is ever called, not raced against it: the
  // signal check this SDK performs sits several awaits deep inside its
  // own request-building code, so aborting only after issuing the call
  // would leave the exact moment that check runs, relative to the abort,
  // up to how this SDK version happens to be implemented rather than to
  // anything this test controls.
  controller.abort();

  let caught;
  try {
    await client.responses.create(
      { model: MODEL_TEXT, input: [{ role: 'user', content: 'should never be sent' }] },
      { signal: controller.signal },
    );
  } catch (err) {
    caught = err;
  }

  assert.ok(caught, 'create() against an already-aborted signal did not reject at all');
  assert.ok(caught instanceof APIUserAbortError, `${caught} is not an APIUserAbortError`);
});

test('input_items.list is directly async-iterable without a manual page loop', async () => {
  const client = makeClient();
  const resp = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'pagination probe' }],
  });

  // client.responses.inputItems.list() returns a thenable that is itself
  // async-iterable: a caller never has to await it first, check has_more,
  // and fetch a next page by hand for this to terminate cleanly on a
  // single-page result.
  const items = [];
  for await (const item of client.responses.inputItems.list(resp.id)) {
    items.push(item);
  }

  assert.strictEqual(items.length, 1);
  assert.strictEqual(items[0].type, 'message');
  assert.strictEqual(items[0].content[0].text, 'pagination probe');
});

const EXPECTED_TEST_COUNT = 10;

async function main() {
  if (tests.length !== EXPECTED_TEST_COUNT) {
    process.stderr.write(
      `FATAL: registered ${tests.length} test(s), expected exactly ${EXPECTED_TEST_COUNT}; a suite ` +
        'that silently registers fewer tests than it defines must not be mistaken for a passing run\n',
    );
    process.exit(1);
  }

  const failures = [];
  const skipped = [];
  let ran = 0;

  for (const t of tests) {
    process.stdout.write(`RUN  ${t.name}\n`);
    try {
      await t.fn();
      ran++;
      process.stdout.write(`PASS ${t.name}\n`);
    } catch (err) {
      ran++;
      if (err instanceof SkipTest) {
        skipped.push({ name: t.name, reason: err.message });
        process.stdout.write(`SKIP ${t.name}: ${err.message}\n`);
        continue;
      }
      failures.push({ name: t.name, err });
      process.stdout.write(`FAIL ${t.name}: ${err && err.stack ? err.stack : err}\n`);
    }
  }

  if (ran !== EXPECTED_TEST_COUNT) {
    process.stderr.write(`FATAL: ran ${ran} test(s), expected exactly ${EXPECTED_TEST_COUNT}\n`);
    process.exit(1);
  }

  // unittest's own skip bookkeeping is what the sibling Python suite
  // leans on for this same check; this hand-rolled runner has no
  // framework to lean on, so SkipTest and this check are what stand in
  // for it. A suite where every test called skip would still reach this
  // point having run exactly EXPECTED_TEST_COUNT of them and otherwise
  // look like a clean pass without it.
  if (skipped.length > 0) {
    process.stderr.write(
      `FAILED: ${skipped.length} of ${ran} test(s) were skipped rather than actually asserting anything:\n`,
    );
    for (const s of skipped) {
      process.stderr.write(`  - ${s.name}: ${s.reason}\n`);
    }
    process.exit(1);
  }

  if (failures.length > 0) {
    process.stderr.write(`FAILED: ${failures.length} of ${ran} openai node sdk assertion(s) failed\n`);
    process.exit(1);
  }

  console.log(`all node sdk assertions passed (${ran} tests)`);
  process.exit(0);
}

await main();
