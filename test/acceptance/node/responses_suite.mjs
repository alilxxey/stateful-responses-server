import assertModule from 'node:assert/strict';
import OpenAI from 'openai';

// assertionCount tracks how many assert.* calls happened during whichever
// test is currently running (reset per test in main() below). Wrapping the
// module in a Proxy, rather than trusting each test to report its own
// count, is what makes the count trustworthy: every test in this file
// calls assert.strictEqual/assert.ok/assert.deepStrictEqual exclusively
// through this one imported binding, so nothing here can under-count
// without every test in the suite failing to compile against `assert`
// at all. A test that returns early - the realistic way a future
// contributor disables one on an unset environment variable, more likely
// than registering zero tests at all - runs, throws nothing, and calls
// no assertion, so this is what actually catches it: SkipTest only
// catches a test that KNOWS to say so.
let assertionCount = 0;
const assert = new Proxy(assertModule, {
  get(target, prop, receiver) {
    const value = Reflect.get(target, prop, receiver);
    if (typeof value !== 'function') {
      return value;
    }
    return (...args) => {
      assertionCount++;
      return value.apply(target, args);
    };
  },
});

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

test('a request field the SDK types do not declare still reaches a working turn', async () => {
  const client = makeClient();
  // chat_template_kwargs is a vendor extension this server forwards
  // opaquely to the /v1/chat/completions upstream; the OpenAI Node SDK's own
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

  // stream.controller.signal.aborted is true the instant abort() above
  // returns, regardless of anything the server did, so it proves nothing
  // about this project. What is worth proving is that neither the server
  // nor the SDK's own connection handling was left in a broken state by
  // reading a stream that ended on an abort rather than a real
  // terminator: a fresh, unrelated turn on the same client, right after,
  // still completes normally.
  const followUp = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'still usable after an aborted stream' }],
  });
  assert.strictEqual(followUp.status, 'completed');
});

test('breaking out of a stream without an explicit abort still runs cleanup', async () => {
  const client = makeClient();
  const stream = await client.responses.create({
    model: MODEL_TEXT,
    input: [{ role: 'user', content: 'stream please' }],
    stream: true,
  });

  let count = 0;
  for await (const event of stream) {
    count++;
    // A plain break, unlike the sibling test above, never touches
    // stream.controller at all: the only thing that can call abort() here
    // is the async generator's own for-await protocol, invoking the
    // iterator's return() method on the way out of the loop, which is
    // exactly the path a real caller takes by writing ordinary control
    // flow with no idea an AbortController even exists.
    if (count === 1) {
      break;
    }
  }

  assert.strictEqual(count, 1);
  assert.strictEqual(
    stream.controller.signal.aborted,
    true,
    "breaking out of the loop did not run the SDK's own implicit cleanup",
  );
});

test('input_items.list auto-paginates across a real second request', async () => {
  const client = makeClient();

  // The server's own default page size is 20 (maxListLimit in
  // internal/api/get_response.go): sending fewer input items than that
  // would let a service that under-reports has_more, or an SDK that never
  // actually asks for a second page, pass unnoticed. 25 forces both a real
  // has_more:true on the first page and a real second GET to finish
  // reading the rest.
  const totalItems = 25;
  const input = [];
  for (let i = 0; i < totalItems; i++) {
    input.push({ role: 'user', content: `pagination item ${i}` });
  }
  const resp = await client.responses.create({ model: MODEL_TEXT, input });
  assert.strictEqual(resp.status, 'completed');

  const firstPage = await client.responses.inputItems.list(resp.id, { order: 'asc' });
  assert.strictEqual(firstPage.data.length, 20);
  assert.strictEqual(firstPage.has_more, true);

  // client.responses.inputItems.list() returns a thenable that is itself
  // async-iterable: a caller never has to check has_more or fetch a next
  // page by hand for this to walk every item, including the ones that can
  // only be read by the second request has_more above promised exists.
  const items = [];
  for await (const item of client.responses.inputItems.list(resp.id, { order: 'asc' })) {
    items.push(item);
  }

  assert.strictEqual(items.length, totalItems);
  assert.strictEqual(items[0].content[0].text, 'pagination item 0');
  assert.strictEqual(items[totalItems - 1].content[0].text, `pagination item ${totalItems - 1}`);
});

const EXPECTED_TEST_COUNT = 9;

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
    assertionCount = 0;
    try {
      await t.fn();
      ran++;
      if (assertionCount === 0) {
        failures.push({
          name: t.name,
          err: new Error('test completed without calling a single assert.* - an early return silently reads as a pass without this check'),
        });
        process.stdout.write(`FAIL ${t.name}: made no assertions\n`);
        continue;
      }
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
