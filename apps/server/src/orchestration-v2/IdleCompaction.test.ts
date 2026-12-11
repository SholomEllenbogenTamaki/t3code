import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { describe, expect, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointScopeId,
  CommandId,
  EventId,
  IDLE_COMPACTION_TEXT,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as TestClock from "effect/testing/TestClock";

import { ClaudeProviderCapabilitiesV2 } from "./Adapters/ClaudeAdapterV2.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import { idleCompactionWindow, type IdleCompactionRecords } from "./IdleCompaction.ts";
import * as IdleCompactionService from "./IdleCompactionService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

const NOW_MS = Date.parse("2026-10-19T12:00:00.000Z");
const MINUTE_MS = 60_000;
const at = (offset = 0) => DateTime.makeUnsafe(NOW_MS + offset);
const threadId = ThreadId.make("idle-thread");
const runId = RunId.make("run-1");
const instanceId = ProviderInstanceId.make("claudeAgent");
const providerThreadId = ProviderThreadId.make("provider-thread");
const modelSelection = { instanceId, model: "claude-opus-5-5" };

const makeStubAdapter = (
  targetInstanceId: ProviderInstanceId,
  driver: ProviderDriverKind,
  capabilities: typeof ClaudeProviderCapabilitiesV2 | typeof CodexProviderCapabilitiesV2,
): ProviderAdapter.ProviderAdapterV2["Service"] => ({
  instanceId: targetInstanceId,
  driver,
  getCapabilities: () => Effect.succeed(capabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("IdleCompaction test does not execute provider turns"),
});

const stubAdapters = [
  makeStubAdapter(
    ProviderInstanceId.make("claudeAgent"),
    ProviderDriverKind.make("claudeAgent"),
    ClaudeProviderCapabilitiesV2,
  ),
  makeStubAdapter(
    ProviderInstanceId.make("codex"),
    ProviderDriverKind.make("codex"),
    CodexProviderCapabilitiesV2,
  ),
];

function records(
  usage: { readonly usedTokens?: number; readonly cacheExpiresInMs?: number } = {},
): { -readonly [Key in keyof IdleCompactionRecords]: IdleCompactionRecords[Key] } {
  const messageId = MessageId.make("message-1");
  const nodeId = NodeId.make("root-node");
  return {
    thread: {
      id: threadId,
      projectId: ProjectId.make("project"),
      title: "Idle thread",
      createdBy: "user",
      creationSource: "web",
      providerInstanceId: instanceId,
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: providerThreadId,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdAt: at(-MINUTE_MS),
      updatedAt: at(),
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: at(),
      deletedAt: null,
    },
    runs: [
      {
        id: runId,
        threadId,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId,
        userMessageId: messageId,
        rootNodeId: nodeId,
        activeAttemptId: null,
        status: "completed",
        requestedAt: at(-MINUTE_MS),
        startedAt: at(-MINUTE_MS),
        completedAt: at(),
        checkpointId: null,
        contextHandoffId: null,
      },
    ],
    messages: [
      {
        id: messageId,
        threadId,
        runId,
        nodeId,
        role: "user",
        text: "Explain this code",
        attachments: [],
        streaming: false,
        createdBy: "user",
        creationSource: "web",
        createdAt: at(-MINUTE_MS),
        updatedAt: at(-MINUTE_MS),
      },
    ],
    providerThreads: [
      {
        id: providerThreadId,
        driver: ProviderDriverKind.make("claudeAgent"),
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: threadId,
        ownerNodeId: nodeId,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        pendingBackgroundTasks: [],
        createdAt: at(-MINUTE_MS),
        updatedAt: at(),
      },
    ],
    providerTurns: [
      {
        id: ProviderTurnId.make("provider-turn-1"),
        providerThreadId,
        nodeId,
        runAttemptId: null,
        nativeTurnRef: null,
        ordinal: 1,
        status: "completed",
        startedAt: at(-MINUTE_MS),
        completedAt: at(),
        tokenUsage: {
          usedTokens: usage.usedTokens ?? 250_000,
          ...(usage.cacheExpiresInMs === undefined
            ? {}
            : { promptCacheExpiresAt: DateTime.formatIso(at(usage.cacheExpiresInMs)) }),
          updatedAt: DateTime.formatIso(at()),
        },
      },
    ],
    runtimeRequests: [],
    turnItems: [],
    contextTransfers: [],
  };
}

function seedEventsFromRecords(
  data: IdleCompactionRecords,
): ReadonlyArray<OrchestrationV2DomainEvent> {
  const events: OrchestrationV2DomainEvent[] = [
    {
      id: EventId.make("seed:thread"),
      type: "thread.created",
      threadId: data.thread.id,
      occurredAt: data.thread.createdAt,
      payload: data.thread,
    },
    ...data.providerThreads.map((providerThread, index): OrchestrationV2DomainEvent => ({
      id: EventId.make(`seed:pt:${index}`),
      type: "provider-thread.updated",
      threadId: data.thread.id,
      occurredAt: providerThread.updatedAt,
      payload: providerThread,
    })),
    ...data.runs.map((run, index): OrchestrationV2DomainEvent => ({
      id: EventId.make(`seed:run:${index}`),
      type: "run.created",
      threadId: data.thread.id,
      runId: run.id,
      occurredAt: run.requestedAt,
      payload: run,
    })),
    ...data.messages.map((message, index): OrchestrationV2DomainEvent => ({
      id: EventId.make(`seed:msg:${index}`),
      type: "message.updated",
      threadId: data.thread.id,
      ...(message.runId === null ? {} : { runId: message.runId }),
      occurredAt: message.updatedAt,
      payload: message,
    })),
    ...data.providerTurns.map((turn, index): OrchestrationV2DomainEvent => ({
      id: EventId.make(`seed:turn:${index}`),
      type: "provider-turn.updated",
      threadId: data.thread.id,
      occurredAt: turn.completedAt ?? turn.startedAt ?? data.thread.updatedAt,
      payload: turn,
    })),
  ];
  return events;
}

const spanDoneTracer = (spanName: string, done: Deferred.Deferred<void>) =>
  Tracer.make({
    span(options) {
      const span = new Tracer.NativeSpan(options);
      const end = span.end.bind(span);
      span.end = (...args) => {
        end(...args);
        if (span.name === spanName) Deferred.doneUnsafe(done, Effect.void);
      };
      return span;
    },
  });

describe("idleCompactionWindow", () => {
  it("skips small contexts, unknown expiry, other providers, switched threads, compactions, and side chats", () => {
    const cache = { cacheExpiresInMs: 60 * MINUTE_MS };
    expect(idleCompactionWindow(records({ ...cache, usedTokens: 199_999 }), NOW_MS)).toBeNull();
    expect(idleCompactionWindow(records(), NOW_MS)).toBeNull();
    const codex = records(cache);
    codex.providerThreads = [
      { ...codex.providerThreads[0]!, driver: ProviderDriverKind.make("codex") },
    ];
    expect(idleCompactionWindow(codex, NOW_MS)).toBeNull();
    const switched = records(cache);
    switched.thread = { ...switched.thread, providerInstanceId: ProviderInstanceId.make("codex") };
    expect(idleCompactionWindow(switched, NOW_MS)).toBeNull();
    const compacted = records(cache);
    compacted.messages = [{ ...compacted.messages[0]!, text: "/compact" }];
    expect(idleCompactionWindow(compacted, NOW_MS)).toBeNull();
    const steered = records(cache);
    steered.runs = [
      ...steered.runs,
      {
        ...steered.runs[0]!,
        id: RunId.make("run-2"),
        ordinal: 2,
        userMessageId: MessageId.make("message-2"),
        status: "cancelled",
        startedAt: null,
      },
    ];
    expect(idleCompactionWindow(steered, NOW_MS)?.runId).toBe(runId);
    // A turn Claude itself reported as cancelled did run, so it stays the latest.
    steered.runs = steered.runs.map((run) => ({ ...run, startedAt: at(-MINUTE_MS) }));
    expect(idleCompactionWindow(steered, NOW_MS)).toBeNull();
    const archived = records(cache);
    archived.thread = { ...archived.thread, archivedAt: at() };
    expect(idleCompactionWindow(archived, NOW_MS)).toBeNull();
    const sideChat = records(cache);
    expect(idleCompactionWindow(sideChat, NOW_MS)).not.toBeNull();
    sideChat.thread = {
      ...sideChat.thread,
      lineage: { ...sideChat.thread.lineage, relationshipToParent: "fork", sideChat: true },
    };
    expect(idleCompactionWindow(sideChat, NOW_MS)).toBeNull();
  });
});

describe("IdleCompactionService", () => {
  it.effect.each([
    { mode: "onReturn", reads: 0 },
    { mode: "beforeCacheExpires", reads: 1 },
    { mode: "beforeCacheExpires", override: "off", reads: 0 },
    { mode: "beforeCacheExpires", projectDisabled: true, reads: 0 },
    { mode: "beforeCacheExpires", driver: "codex", instance: "codex", reads: 0 },
    { mode: "beforeCacheExpires", unconfigured: true, reads: 1 },
  ] as const)(
    "loads history only for eligible idle compaction: $mode/$override/$enabled/$projectDisabled/$instance/$unconfigured",
    (scenario) => {
      const test = {
        override: "default",
        enabled: true,
        projectDisabled: false,
        ...scenario,
      } as const;
      return Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const selectedInstance = ProviderInstanceId.make(
          "instance" in test ? test.instance : "claudeAgent",
        );
        const driver = ProviderDriverKind.make("driver" in test ? test.driver : "claudeAgent");
        const base = records({ cacheExpiresInMs: 2 * MINUTE_MS });
        const data: IdleCompactionRecords = {
          ...base,
          thread: {
            ...base.thread,
            providerInstanceId: selectedInstance,
            modelSelection: { ...base.thread.modelSelection, instanceId: selectedInstance },
          },
          runs: base.runs.map((run) => ({
            ...run,
            providerInstanceId: selectedInstance,
            modelSelection: { ...run.modelSelection, instanceId: selectedInstance },
          })),
          providerThreads: base.providerThreads.map((thread) => ({
            ...thread,
            driver,
            providerInstanceId: selectedInstance,
          })),
        };
        let historyReads = 0;
        const done = yield* Deferred.make<void>();
        const layerRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "idle-compaction-eligibility" },
          ProviderAdapterRegistry.layerFromAdapters(stubAdapters),
          {
            runEffectWorker: false,
            settings: {
              idleCompaction: test.mode,
              providerInstances:
                "unconfigured" in test
                  ? {}
                  : {
                      [selectedInstance]: {
                        driver,
                        enabled: test.enabled,
                        config: { idleCompaction: test.override },
                      },
                    },
              projectSettingsOverrides: test.projectDisabled
                ? {
                    [data.thread.projectId]: {
                      providerInstances: { [selectedInstance]: { enabled: false } },
                    },
                  }
                : {},
            },
            wrapProjectionStore: (store) => ({
              ...store,
              getThreadRecords: (id, keys, options) => {
                if (options?.latestProviderTurnUsageOnly === true) historyReads++;
                return store.getThreadRecords(id, keys, options);
              },
            }),
          },
        );

        const compactionCount = yield* Effect.scoped(
          Effect.gen(function* () {
            const sink = yield* EventSink.EventSinkV2;
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            const projections = yield* ProjectionStore.ProjectionStoreV2;
            yield* sink.write({ events: seedEventsFromRecords(data) });
            const afterSeed = yield* sink.latestSequence();
            const service = yield* IdleCompactionService.makeWithScheduledTaskLookup(() =>
              Effect.succeed(null),
            ).pipe(
              Effect.provideService(Orchestrator.OrchestratorV2, {
                ...orchestrator,
                streamDomainEvents: orchestrator.streamDomainEventsFrom(afterSeed),
              }),
            );
            yield* service.start();
            yield* sink.write({
              events: [
                {
                  id: EventId.make("idle-completed"),
                  type: "run.updated",
                  threadId,
                  runId,
                  occurredAt: at(),
                  payload: data.runs[0]!,
                },
              ],
            });
            yield* Deferred.await(done);
            const projection = yield* projections.getThreadProjection(threadId);
            return projection.messages.filter((message) => message.text === IDLE_COMPACTION_TEXT)
              .length;
          }),
        ).pipe(
          Effect.provide(layerRuntime),
          Effect.withTracer(spanDoneTracer("IdleCompactionService.compactWhenDue", done)),
        );
        expect(historyReads).toBe(test.reads);
        expect(compactionCount).toBe(test.reads);
      });
    },
  );

  it.effect("keeps the latest run's compaction when an earlier run reports completed again", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const base = records({ cacheExpiresInMs: 10 * MINUTE_MS });
      const laterRunId = RunId.make("run-2");
      const laterMessageId = MessageId.make("message-2");
      const earlierRun = base.runs[0]!;
      const laterRun = {
        ...earlierRun,
        id: laterRunId,
        ordinal: 2,
        userMessageId: laterMessageId,
      };
      const cancelledRun = {
        ...earlierRun,
        id: RunId.make("run-3"),
        ordinal: 3,
        userMessageId: MessageId.make("message-3"),
        status: "cancelled" as const,
        startedAt: null,
      };
      const data: IdleCompactionRecords = {
        ...base,
        runs: [earlierRun, laterRun, cancelledRun],
        messages: [
          ...base.messages,
          { ...base.messages[0]!, id: laterMessageId, runId: laterRunId, text: "Keep going" },
        ],
        providerThreads: [{ ...base.providerThreads[0]!, lastRunOrdinal: 2 }],
      };
      const layerRuntime = ProviderReplayHarness.layerWithRegistry(
        { name: "idle-compaction-latest-run" },
        ProviderAdapterRegistry.layerFromAdapters(stubAdapters),
        {
          runEffectWorker: false,
          settings: { idleCompaction: "beforeCacheExpires" },
        },
      );

      const compactionMessageIds = yield* Effect.scoped(
        Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          yield* sink.write({ events: seedEventsFromRecords(data) });
          const afterSeed = yield* sink.latestSequence();
          const service = yield* IdleCompactionService.makeWithScheduledTaskLookup(() =>
            Effect.succeed(null),
          ).pipe(
            Effect.provideService(Orchestrator.OrchestratorV2, {
              ...orchestrator,
              streamDomainEvents: orchestrator.streamDomainEventsFrom(afterSeed),
            }),
          );
          yield* service.start();
          // A delegated completion on the earlier run lands after the later run completed.
          yield* sink.write({
            events: [
              {
                id: EventId.make(`completed-${laterRun.id}`),
                type: "run.updated",
                threadId,
                runId: laterRun.id,
                occurredAt: at(),
                payload: laterRun,
              },
              {
                id: EventId.make(`completed-${earlierRun.id}`),
                type: "run.updated",
                threadId,
                runId: earlierRun.id,
                occurredAt: at(),
                payload: earlierRun,
              },
            ],
          });
          const compacted = yield* sink.stream({ threadId, afterSequence: afterSeed }).pipe(
            Stream.filter(
              ({ event }) =>
                event.type === "message.updated" && event.payload.text === IDLE_COMPACTION_TEXT,
            ),
            Stream.take(1),
            Stream.runDrain,
            Effect.forkChild,
          );
          yield* Effect.yieldNow;
          yield* TestClock.adjust(9 * MINUTE_MS);
          yield* Fiber.join(compacted);
          const projection = yield* projections.getThreadProjection(threadId);
          return projection.messages
            .filter((message) => message.text === IDLE_COMPACTION_TEXT)
            .map((message) => message.id);
        }),
      ).pipe(Effect.provide(layerRuntime));
      expect(compactionMessageIds).toEqual(["idle-compact:idle-thread:run-2"]);
    }),
  );

  it.effect.each([
    { label: "after the cache expires", nextRunInMs: 2 * 60 * MINUTE_MS, dispatches: 1 },
    { label: "while the cache is warm", nextRunInMs: 30 * MINUTE_MS, dispatches: 0 },
    {
      label: "after expiry, but its checkpoint is still capturing",
      nextRunInMs: 2 * 60 * MINUTE_MS,
      capturing: true,
      dispatches: 0,
    },
    {
      label: "after expiry, and its capture committed before the effect settled",
      nextRunInMs: 2 * 60 * MINUTE_MS,
      capturing: true,
      captured: true,
      dispatches: 1,
    },
    {
      label: "in a fresh session",
      nextRunInMs: 2 * 60 * MINUTE_MS,
      threadMode: "fresh_session",
      dispatches: 0,
    },
  ] as const)("compacts a scheduled run at once when its next run is $label", (test) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW_MS);
      const taskId = ScheduledTaskId.make("task-1");
      const base = records({ cacheExpiresInMs: 60 * MINUTE_MS });
      const data: IdleCompactionRecords = {
        ...base,
        runs: base.runs.map((run) =>
          "captured" in test ? { ...run, checkpointId: CheckpointId.make("checkpoint-1") } : run,
        ),
        messages: [{ ...base.messages[0]!, scheduledTaskId: taskId }],
      };
      const done = yield* Deferred.make<void>();
      const layerRuntime = ProviderReplayHarness.layerWithRegistry(
        { name: "idle-compaction-scheduled" },
        ProviderAdapterRegistry.layerFromAdapters(stubAdapters),
        {
          runEffectWorker: false,
          settings: { idleCompaction: "onReturn" },
        },
      );

      const compactionCount = yield* Effect.scoped(
        Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const projections = yield* ProjectionStore.ProjectionStoreV2;
          yield* sink.write({ events: seedEventsFromRecords(data) });
          const afterSeed = yield* sink.latestSequence();
          if ("capturing" in test) {
            yield* outbox.enqueue([
              {
                id: "effect:checkpoint-capture",
                commandId: CommandId.make("command:checkpoint-capture"),
                threadId,
                request: {
                  type: "checkpoint.capture",
                  runId,
                  scopeId: CheckpointScopeId.make("scope:1"),
                },
              },
            ]);
          }
          const service = yield* IdleCompactionService.makeWithScheduledTaskLookup(() =>
            Effect.succeed({
              id: taskId,
              title: "Daily check",
              prompt: "Check the build",
              enabled: true,
              schedule: { type: "interval", everyMs: test.nextRunInMs },
              projectId: data.thread.projectId,
              threadId,
              threadMode: "threadMode" in test ? test.threadMode : "continue",
              workspaceStrategy: { type: "root" },
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              createdBy: "user",
              creationSource: "web",
              createdAt: DateTime.formatIso(at(-MINUTE_MS)),
              updatedAt: DateTime.formatIso(at()),
              lastRunAt: DateTime.formatIso(at(-MINUTE_MS)),
              nextRunAt: DateTime.formatIso(at(test.nextRunInMs)),
              lastRunStatus: "succeeded",
              lastRunError: null,
              runCount: 1,
            }),
          ).pipe(
            Effect.provideService(Orchestrator.OrchestratorV2, {
              ...orchestrator,
              streamDomainEvents: orchestrator.streamDomainEventsFrom(afterSeed),
            }),
          );
          yield* service.start();
          yield* sink.write({
            events: [
              {
                id: EventId.make("scheduled-completed"),
                type: "run.updated",
                threadId,
                runId,
                occurredAt: at(),
                payload: data.runs[0]!,
              },
            ],
          });
          yield* Deferred.await(done);
          const projection = yield* projections.getThreadProjection(threadId);
          return projection.messages.filter((message) => message.text === IDLE_COMPACTION_TEXT)
            .length;
        }),
      ).pipe(
        Effect.provide(layerRuntime),
        Effect.withTracer(spanDoneTracer("IdleCompactionService.compactWhenDue", done)),
      );
      expect(compactionCount).toBe(test.dispatches);
    }),
  );
});
