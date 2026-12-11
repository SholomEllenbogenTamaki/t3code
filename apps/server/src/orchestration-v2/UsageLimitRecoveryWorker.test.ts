import { assert, describe, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as EventSink from "./EventSink.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import { limitRecoveryCommand } from "./UsageLimitRecoveryWorker.ts";

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const queries = yield* Queue.unbounded<number>();
    const threadId = ThreadId.make("thread:idle-sweep");
    const runId = RunId.make("run:idle-sweep");
    const nodeId = NodeId.make("node:idle-sweep");
    const instanceId = ProviderInstanceId.make("codex");
    const modelSelection = { instanceId, model: "gpt-5.4" };
    const startUtc = DateTime.makeUnsafe(startMs);
    const resetAtIso = DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000));

    const layerRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-idle" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      {
        runEffectWorker: false,
        settings: {
          autoResumeLimitedThreads: true,
          snoozeLimitedThreads: false,
        },
        wrapProjectionStore: (store) => ({
          ...store,
          getLimitRecoveryCandidates: (input) =>
            Clock.currentTimeMillis.pipe(
              Effect.tap((nowMs) => Queue.offer(queries, nowMs - startMs)),
              Effect.andThen(store.getLimitRecoveryCandidates(input)),
            ),
        }),
      },
    );

    yield* Effect.scoped(
      Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        // Seed one thread whose armed auto-resume resets at +60s so getLimitRecoveryWakeAt returns +60s.
        yield* sink.write({
          events: [
            {
              id: EventId.make("seed:thread"),
              type: "thread.created",
              threadId,
              occurredAt: startUtc,
              payload: {
                id: threadId,
                projectId: ProjectId.make("project:idle-sweep"),
                title: "Limited thread",
                createdBy: "user",
                creationSource: "web",
                providerInstanceId: instanceId,
                modelSelection,
                runtimeMode: "full-access",
                interactionMode: "default",
                branch: null,
                worktreePath: null,
                activeProviderThreadId: null,
                lineage: {
                  parentThreadId: null,
                  relationshipToParent: null,
                  rootThreadId: threadId,
                },
                forkedFrom: null,
                limitRecovery: {
                  runId,
                  resetAt: resetAtIso,
                  autoResume: true,
                },
                createdAt: startUtc,
                updatedAt: startUtc,
                archivedAt: null,
                settledOverride: null,
                settledAt: null,
                lastVisitedAt: null,
                deletedAt: null,
              },
            },
          ],
        });

        yield* Layer.build(UsageLimitRecoveryWorker.layer.pipe(Layer.provide(Scheduler.layer)));

        assert.equal(yield* Queue.take(queries), 0);
        // Eleven idle ticks before the recorded wake time, then the wake tick itself.
        yield* TestClock.adjust("60 seconds");
        assert.equal(yield* Queue.take(queries), 60_000);

        yield* sink.write({
          events: [
            {
              id: EventId.make("event:streaming-item"),
              type: "turn-item.updated",
              threadId,
              occurredAt: DateTime.makeUnsafe(startMs + 60_000),
              payload: {
                id: TurnItemId.make("item:assistant"),
                threadId,
                runId,
                nodeId,
                parentItemId: null,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                ordinal: 1,
                type: "assistant_message",
                messageId: MessageId.make("msg:assistant"),
                text: "Thinking",
                streaming: true,
                status: "running",
                title: null,
                startedAt: DateTime.makeUnsafe(startMs + 60_000),
                completedAt: null,
                updatedAt: DateTime.makeUnsafe(startMs + 60_000),
              },
            },
          ],
        });
        yield* TestClock.adjust("30 seconds");

        yield* sink.write({
          events: [
            {
              id: EventId.make("event:failed-run"),
              type: "run.updated",
              threadId,
              runId,
              occurredAt: DateTime.makeUnsafe(startMs + 90_000),
              payload: {
                id: runId,
                threadId,
                ordinal: 1,
                providerInstanceId: instanceId,
                modelSelection,
                providerThreadId: null,
                userMessageId: MessageId.make("msg:idle-sweep"),
                rootNodeId: nodeId,
                activeAttemptId: null,
                status: "failed",
                requestedAt: startUtc,
                startedAt: startUtc,
                completedAt: DateTime.makeUnsafe(startMs + 90_000),
                checkpointId: null,
                contextHandoffId: null,
              },
            },
          ],
        });
        yield* TestClock.adjust("5 seconds");
        // A streaming item at 90s does not wake it; the failed run does on the 95s tick.
        assert.equal(yield* Queue.take(queries), 95_000);
      }),
    ).pipe(Effect.provide(layerRuntime));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });
});
