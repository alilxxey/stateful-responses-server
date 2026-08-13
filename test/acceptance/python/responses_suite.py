import json
import os
import sys
import unittest

import openai

# The harness hands this suite exactly two facts about the server it just
# booted: where it listens and which bearer it accepts. Anything else this
# suite needs (which fake models are registered, what each one scripts) is
# read from internal/fakeupstream's own fixtures, restated here as literal
# expected values rather than imported, since a real client has no import
# path into this server's own internals either.
BASE_URL = os.environ["SRS_BASE_URL"].rstrip("/") + "/v1"
API_KEY = os.environ["SRS_API_KEY"]

MODEL_TEXT = "fake-text"
MODEL_REASONING = "fake-reasoning"
MODEL_INLINE_THINK = "fake-inline-think"
MODEL_TOOLS = "fake-tools"
MODEL_LENGTH = "fake-length"

# The number of unittest.TestCase methods this file defines. main() checks
# the loader actually collected this many before running anything: a suite
# that quietly discovers zero tests - a bad file layout, an import that
# silently swallowed every class definition - would otherwise print a clean
# "OK" summary of nothing and exit zero exactly like a real pass does.
EXPECTED_TEST_COUNT = 12

TOOL_DEFINITION = {
    "type": "function",
    "name": "get_weather",
    "description": "look up the weather for a city",
    "parameters": {
        "type": "object",
        "properties": {"city": {"type": "string"}},
        "required": ["city"],
    },
    "strict": False,
}


def make_client(api_key=None):
    # max_retries=0: a retried request would still eventually reach the
    # same deterministic fake fixture, but a retry's own backoff sleep is
    # exactly the kind of incidental timing this suite must not depend on
    # to pass, and a real failure hidden behind a successful retry is a
    # failure this suite exists to catch, not smooth over.
    return openai.OpenAI(
        api_key=api_key or API_KEY,
        base_url=BASE_URL,
        max_retries=0,
        timeout=30.0,
    )


class ResponsesSuite(unittest.TestCase):
    def setUp(self):
        self.client = make_client()

    def test_non_streaming_create_reports_real_values(self):
        resp = self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "say hello"}],
        )

        self.assertEqual(resp.status, "completed")
        self.assertEqual(resp.output_text, "Hello")

        # A client whose own id column is bounded to 64 characters cannot
        # store a longer one; both the prefix and the length ceiling are
        # asserted directly here, not inferred from one another.
        self.assertTrue(resp.id.startswith("resp_"), resp.id)
        self.assertLessEqual(len(resp.id), 64, resp.id)

        usage = resp.usage
        self.assertEqual(usage.input_tokens, 12)
        self.assertEqual(usage.output_tokens, 4)
        self.assertEqual(usage.total_tokens, 16)
        self.assertEqual(usage.input_tokens_details.cached_tokens, 0)
        self.assertEqual(usage.output_tokens_details.reasoning_tokens, 0)

    def test_retrieve_matches_create_and_input_items_round_trip(self):
        created = self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "retrieve me please"}],
        )

        # A store:true response is durably written before create() answers,
        # so retrieving it immediately, with no wait, must already reflect
        # exactly what create() itself just reported.
        retrieved = self.client.responses.retrieve(created.id)
        self.assertEqual(retrieved.id, created.id)
        self.assertEqual(retrieved.status, "completed")
        self.assertEqual(retrieved.output_text, "Hello")

        page = self.client.responses.input_items.list(created.id)
        self.assertEqual(len(page.data), 1)
        item = page.data[0]
        self.assertEqual(item.role, "user")
        self.assertEqual(len(item.content), 1)
        self.assertEqual(item.content[0].type, "input_text")
        self.assertEqual(item.content[0].text, "retrieve me please")

    def test_streaming_event_order_and_terminal_usage(self):
        with self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "stream please"}],
            stream=True,
        ) as stream:
            events = list(stream)

        self.assertEqual(events[0].type, "response.created")
        self.assertEqual(events[-1].type, "response.completed")

        # sequence_number is a durable resume cursor, not merely a field
        # that happens to be present: it must be dense and strictly
        # ascending across the whole stream, not just monotonic within one
        # event family.
        seqs = [ev.sequence_number for ev in events]
        self.assertEqual(seqs, list(range(1, len(events) + 1)))

        deltas = [ev for ev in events if ev.type == "response.output_text.delta"]
        self.assertEqual(
            len(deltas), 1,
            "want exactly one response.output_text.delta; observed event types: %r" % ([ev.type for ev in events],),
        )
        self.assertEqual(deltas[0].delta, "Hello")

        final = events[-1]
        self.assertEqual(final.response.status, "completed")
        self.assertEqual(final.response.output_text, "Hello")
        self.assertEqual(final.response.usage.total_tokens, 16)

    def test_streaming_reasoning_events_and_item(self):
        with self.client.responses.create(
            model=MODEL_REASONING,
            input=[{"role": "user", "content": "why is the sky blue"}],
            stream=True,
        ) as stream:
            events = list(stream)

        self.assertEqual(events[0].type, "response.created")
        self.assertEqual(events[-1].type, "response.completed")

        observed_types = [ev.type for ev in events]

        summary_deltas = [ev for ev in events if ev.type == "response.reasoning_summary_text.delta"]
        self.assertEqual(
            len(summary_deltas), 1,
            "want exactly one response.reasoning_summary_text.delta; observed event types: %r" % (observed_types,),
        )
        self.assertEqual(summary_deltas[0].delta, "Considering the request before answering.")

        text_deltas = [ev for ev in events if ev.type == "response.reasoning_text.delta"]
        self.assertEqual(
            len(text_deltas), 1,
            "want exactly one response.reasoning_text.delta; observed event types: %r" % (observed_types,),
        )
        self.assertEqual(text_deltas[0].delta, "Considering the request before answering.")

        done_events = [ev for ev in events if ev.type == "response.output_item.done"]
        self.assertEqual(
            len(done_events), 2,
            "want exactly two response.output_item.done events; observed event types: %r" % (observed_types,),
        )

        reasoning_item = done_events[0].item
        self.assertEqual(reasoning_item.type, "reasoning")
        self.assertEqual(reasoning_item.status, "completed")
        self.assertTrue(reasoning_item.id.startswith("rs_"), reasoning_item.id)
        self.assertEqual(len(reasoning_item.summary), 1)
        self.assertEqual(reasoning_item.summary[0].text, "Considering the request before answering.")
        self.assertEqual(len(reasoning_item.content), 1)
        self.assertEqual(reasoning_item.content[0].text, "Considering the request before answering.")

        message_item = done_events[1].item
        self.assertEqual(message_item.type, "message")
        self.assertEqual(message_item.content[0].text, "Here is the answer.")

        self.assertEqual(events[-1].response.output_text, "Here is the answer.")

    def test_inline_think_tags_never_reach_output_text(self):
        resp = self.client.responses.create(
            model=MODEL_INLINE_THINK,
            input=[{"role": "user", "content": "think it through"}],
        )

        self.assertEqual(resp.status, "completed")
        self.assertEqual(resp.output_text, "Final answer.")
        # A negative check alone would pass just as well against a response
        # that dropped the thinking text entirely, so it is paired with the
        # positive assertion below that the reasoning survived, intact, in
        # its own item.
        self.assertNotIn("<think>", resp.output_text)
        self.assertNotIn("</think>", resp.output_text)

        reasoning_items = [item for item in resp.output if item.type == "reasoning"]
        self.assertEqual(len(reasoning_items), 1)
        self.assertEqual(reasoning_items[0].summary[0].text, "weighing the options")

        message_items = [item for item in resp.output if item.type == "message"]
        self.assertEqual(len(message_items), 1)
        self.assertEqual(message_items[0].content[0].text, "Final answer.")

    def test_store_false_is_not_retrievable(self):
        resp = self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "do not keep this"}],
            store=False,
        )

        self.assertEqual(resp.status, "completed")
        self.assertFalse(resp.store)
        self.assertEqual(resp.output_text, "Hello")

        # The typed exception alone is the point of this check: store=False
        # must leave nothing behind to retrieve. Its status_code/code fields
        # are already asserted thoroughly by the delete-then-retrieve case
        # below, which is what a genuinely absent response looks like
        # regardless of why it was never there.
        with self.assertRaises(openai.NotFoundError):
            self.client.responses.retrieve(resp.id)

    def test_length_finish_reason_maps_to_incomplete(self):
        resp = self.client.responses.create(
            model=MODEL_LENGTH,
            input=[{"role": "user", "content": "keep going"}],
            max_output_tokens=16,
        )

        self.assertEqual(resp.status, "incomplete")
        self.assertIsNotNone(resp.incomplete_details)
        self.assertEqual(resp.incomplete_details.reason, "max_output_tokens")
        self.assertEqual(resp.output_text, "This answer runs out of budget before it can finish")

    def test_two_turn_tool_call_loop(self):
        first = self.client.responses.create(
            model=MODEL_TOOLS,
            input=[{"role": "user", "content": "what is the weather in Paris?"}],
            tools=[TOOL_DEFINITION],
        )

        self.assertEqual(first.status, "completed")
        calls = [item for item in first.output if item.type == "function_call"]
        self.assertEqual(len(calls), 1)
        call = calls[0]
        self.assertTrue(call.id.startswith("fc_"), call.id)
        self.assertLessEqual(len(call.id), 64)
        self.assertEqual(call.name, "get_weather")
        self.assertEqual(json.loads(call.arguments), {"city": "Paris"})

        second = self.client.responses.create(
            model=MODEL_TOOLS,
            previous_response_id=first.id,
            input=[
                {
                    "type": "function_call_output",
                    "call_id": call.call_id,
                    "output": "sunny and 22C",
                }
            ],
        )

        self.assertEqual(second.status, "completed")
        self.assertEqual(second.previous_response_id, first.id)
        self.assertEqual(second.output_text, "It is sunny in Paris.")

        # The reply text above comes from a fixed fixture regardless of
        # what this turn sent, so it alone cannot prove the tool result was
        # actually threaded through; reading this turn's own stored input
        # back out does.
        follow_up_items = self.client.responses.input_items.list(second.id).data
        self.assertEqual(len(follow_up_items), 1)
        output_item = follow_up_items[0]
        self.assertEqual(output_item.type, "function_call_output")
        self.assertEqual(output_item.call_id, call.call_id)
        self.assertEqual(output_item.output, "sunny and 22C")

    def test_unmodelled_custom_tool_call_item_does_not_fail_turn(self):
        resp = self.client.responses.create(
            model=MODEL_TEXT,
            input=[
                {
                    "type": "custom_tool_call",
                    "call_id": "call_custom_probe",
                    "name": "unsupported_tool",
                    "input": "raw-tool-payload",
                },
                {"role": "user", "content": "hello after the custom tool call"},
            ],
        )

        self.assertEqual(resp.status, "completed")
        self.assertEqual(resp.output_text, "Hello")

        items = self.client.responses.input_items.list(resp.id, order="asc").data
        self.assertEqual(len(items), 2)
        custom_item, message_item = items
        self.assertEqual(custom_item.type, "custom_tool_call")
        self.assertEqual(custom_item.call_id, "call_custom_probe")
        self.assertEqual(custom_item.name, "unsupported_tool")
        self.assertEqual(custom_item.input, "raw-tool-payload")
        self.assertEqual(message_item.type, "message")
        self.assertEqual(message_item.content[0].text, "hello after the custom tool call")

    def test_delete_then_retrieve_is_not_found(self):
        resp = self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "delete me"}],
        )

        deleted = self.client.responses.delete(resp.id)
        self.assertIsNone(deleted)

        with self.assertRaises(openai.NotFoundError) as ctx:
            self.client.responses.retrieve(resp.id)
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(ctx.exception.code, "not_found")

    def test_multi_turn_conversation_chains_previous_response_id(self):
        first = self.client.responses.create(
            model=MODEL_TEXT,
            input=[{"role": "user", "content": "turn one"}],
        )
        second = self.client.responses.create(
            model=MODEL_TEXT,
            previous_response_id=first.id,
            input=[{"role": "user", "content": "turn two"}],
        )

        self.assertEqual(second.status, "completed")
        self.assertEqual(second.previous_response_id, first.id)
        self.assertNotEqual(second.id, first.id)

        # previous_response_id on the response create() just returned comes
        # from this turn's own in-memory history resolution; retrieving it
        # exercises the separate code path that reads the same field back
        # off the stored row, which nothing else in this suite's own
        # previous_response_id coverage happens to retrieve at all.
        retrieved = self.client.responses.retrieve(second.id)
        self.assertEqual(retrieved.previous_response_id, first.id)

        items = self.client.responses.input_items.list(second.id).data
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].content[0].text, "turn two")

    def test_invalid_api_key_raises_typed_authentication_error(self):
        bad_client = make_client(api_key="not-the-real-token")

        with self.assertRaises(openai.AuthenticationError) as ctx:
            bad_client.responses.create(
                model=MODEL_TEXT,
                input=[{"role": "user", "content": "should never reach the model"}],
            )

        exc = ctx.exception
        self.assertEqual(exc.status_code, 401)
        self.assertEqual(exc.code, "invalid_api_key")
        self.assertEqual(exc.type, "authentication_error")


def main():
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromModule(sys.modules[__name__])
    collected = suite.countTestCases()

    if collected != EXPECTED_TEST_COUNT:
        sys.stderr.write(
            "FATAL: collected %d test(s), expected exactly %d; a suite that "
            "silently collects fewer tests than it defines must not be "
            "mistaken for a passing run\n" % (collected, EXPECTED_TEST_COUNT)
        )
        sys.exit(1)

    runner = unittest.TextTestRunner(stream=sys.stdout, verbosity=2)
    result = runner.run(suite)

    if result.testsRun != EXPECTED_TEST_COUNT:
        sys.stderr.write(
            "FATAL: ran %d test(s), expected exactly %d\n" % (result.testsRun, EXPECTED_TEST_COUNT)
        )
        sys.exit(1)

    # unittest counts a skipped test in testsRun, reports it in neither
    # failures nor errors, and leaves wasSuccessful() true: a suite where
    # every single test called self.skipTest(...) still prints a clean "OK"
    # and would exit 0 through every check above. A skip is the realistic
    # way this suite could go quiet - a future contributor gating a test on
    # an environment variable that happens to be unset in CI is the
    # ordinary way that happens, not a suite that discovers zero tests -
    # so it is checked explicitly and unconditionally: this suite has no
    # legitimate reason to ever skip anything against a harness it controls
    # end to end.
    if result.skipped:
        sys.stderr.write(
            "FAILED: %d of %d test(s) were skipped rather than actually asserting anything; "
            "a skip must never be mistaken for a pass here:\n" % (len(result.skipped), result.testsRun)
        )
        for test, reason in result.skipped:
            sys.stderr.write("  - %s: %s\n" % (test, reason))
        sys.exit(1)

    failed = len(result.failures) + len(result.errors)
    if failed or not result.wasSuccessful():
        sys.stderr.write(
            "FAILED: %d of %d openai python sdk assertion(s) failed\n" % (failed, result.testsRun)
        )
        sys.exit(1)

    print("all python sdk assertions passed (%d tests)" % result.testsRun)
    sys.exit(0)


if __name__ == "__main__":
    main()
