import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import {
  ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
  describeAntigravitySubagentLaunches,
} from "../provider/acp/AntigravityChildWork.ts";
import {
  CHILD,
  invokeStep,
  LAUNCH,
  makeProfile,
  ROOT,
} from "../provider/acp/AntigravityChildWork.testkit.ts";
import * as EventSink from "./EventSink.ts";
import * as NativeChildWorkQuery from "./NativeChildWorkQuery.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";

const driver = ProviderDriverKind.make("antigravity");
const instanceId = ProviderInstanceId.make("antigravity");
const projectId = ProjectId.make("project-native-child");
const parentThreadId = ThreadId.make("thread-parent");
const childThreadId = ThreadId.make("thread-child");
const oldChildThreadId = ThreadId.make("thread-old");
const rootNodeId = NodeId.make("node-root");
const subagentNewId = NodeId.make("subagent-new");
const subagentOldId = NodeId.make("subagent-old");
const providerRootId = ProviderThreadId.make("provider-root");
const providerOtherId = ProviderThreadId.make("provider-other");
const runRootId = RunId.make("run-root");
const runRootEarlierId = RunId.make("run-root-earlier");
const runOtherId = RunId.make("run-other");
const attemptRootId = RunAttemptId.make("attempt-root");
const attemptRootEarlierId = RunAttemptId.make("attempt-root-earlier");
const modelSelection = { instanceId, model: "antigravity-model" };
const launch = describeAntigravitySubagentLaunches([LAUNCH]);

const seedEvents = (
  now: DateTime.Utc,
  olderRun: RunId,
  rootThreadSession: string,
): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const baseThread = {
    projectId,
    providerInstanceId: instanceId,
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
    branch: null,
    worktreePath: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
  return [
    {
      id: EventId.make("seed:parent-thread"),
      type: "thread.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        ...baseThread,
        id: parentThreadId,
        title: "Parent",
        createdBy: "user",
        creationSource: "web",
        activeProviderThreadId: providerRootId,
        lineage: {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: parentThreadId,
        },
        forkedFrom: null,
      },
    },
    {
      id: EventId.make("seed:child-thread"),
      type: "thread.created",
      threadId: childThreadId,
      occurredAt: now,
      payload: {
        ...baseThread,
        id: childThreadId,
        title: launch.title,
        createdBy: "agent",
        creationSource: "provider",
        activeProviderThreadId: null,
        lineage: {
          parentThreadId,
          relationshipToParent: "subagent",
          rootThreadId: parentThreadId,
        },
        forkedFrom: { type: "node", nodeId: subagentNewId },
      },
    },
    {
      id: EventId.make("seed:provider-root"),
      type: "provider-thread.updated",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: providerRootId,
        driver,
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: parentThreadId,
        ownerNodeId: null,
        nativeThreadRef: { driver, nativeId: rootThreadSession, strength: "strong" },
        nativeConversationHeadRef: null,
        status: "active",
        firstRunOrdinal: 1,
        lastRunOrdinal: 2,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      },
    },
    {
      id: EventId.make("seed:provider-other"),
      type: "provider-thread.updated",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: providerOtherId,
        driver,
        providerInstanceId: instanceId,
        providerSessionId: null,
        appThreadId: parentThreadId,
        ownerNodeId: null,
        nativeThreadRef: {
          driver,
          nativeId: "00000000-0000-4000-8000-000000000000",
          strength: "strong",
        },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 3,
        lastRunOrdinal: 3,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      },
    },
    {
      id: EventId.make("seed:run-root"),
      type: "run.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: runRootId,
        threadId: parentThreadId,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: providerRootId,
        userMessageId: MessageId.make("msg-root"),
        rootNodeId,
        activeAttemptId: attemptRootId,
        status: "completed",
        requestedAt: now,
        startedAt: now,
        completedAt: now,
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make("seed:run-root-earlier"),
      type: "run.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: runRootEarlierId,
        threadId: parentThreadId,
        ordinal: 2,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: providerRootId,
        userMessageId: MessageId.make("msg-root-earlier"),
        rootNodeId,
        activeAttemptId: attemptRootEarlierId,
        status: "completed",
        requestedAt: now,
        startedAt: now,
        completedAt: now,
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make("seed:run-other"),
      type: "run.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: runOtherId,
        threadId: parentThreadId,
        ordinal: 3,
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId: providerOtherId,
        userMessageId: MessageId.make("msg-other"),
        rootNodeId,
        activeAttemptId: null,
        status: "completed",
        requestedAt: now,
        startedAt: now,
        completedAt: now,
        checkpointId: null,
        contextHandoffId: null,
      },
    },
    {
      id: EventId.make("seed:attempt-root"),
      type: "run-attempt.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: attemptRootId,
        runId: runRootId,
        attemptOrdinal: 1,
        rootNodeId,
        providerInstanceId: instanceId,
        providerThreadId: providerRootId,
        providerTurnId: null,
        nativeThreadId: ROOT,
        reason: "initial",
        status: "completed",
        startedAt: now,
        completedAt: now,
      },
    },
    {
      id: EventId.make("seed:attempt-root-earlier"),
      type: "run-attempt.created",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: attemptRootEarlierId,
        runId: runRootEarlierId,
        attemptOrdinal: 1,
        rootNodeId,
        providerInstanceId: instanceId,
        providerThreadId: providerRootId,
        providerTurnId: null,
        nativeThreadId: ROOT,
        reason: "initial",
        status: "completed",
        startedAt: now,
        completedAt: now,
      },
    },
    {
      id: EventId.make("seed:subagent-new"),
      type: "subagent.updated",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: subagentNewId,
        threadId: parentThreadId,
        runId: runRootId,
        parentNodeId: rootNodeId,
        origin: "provider_native",
        createdBy: "agent",
        driver,
        providerInstanceId: instanceId,
        providerThreadId: providerRootId,
        childThreadId,
        nativeTaskRef: {
          driver,
          nativeId: "35bea692fa95447fbdae6333fec5515f",
          strength: "strong",
        },
        ...launch,
        model: null,
        status: "completed",
        result: null,
        startedAt: now,
        updatedAt: now,
        completedAt: now,
      },
    },
    {
      id: EventId.make("seed:subagent-old"),
      type: "subagent.updated",
      threadId: parentThreadId,
      occurredAt: now,
      payload: {
        id: subagentOldId,
        threadId: parentThreadId,
        runId: olderRun,
        parentNodeId: rootNodeId,
        origin: "provider_native",
        createdBy: "agent",
        driver,
        providerInstanceId: instanceId,
        providerThreadId: providerRootId,
        childThreadId: oldChildThreadId,
        nativeTaskRef: { driver, nativeId: "0ld", strength: "strong" },
        title: ANTIGRAVITY_SUBAGENT_BATCH_TITLE,
        prompt: "Running",
        model: null,
        status: "running",
        result: null,
        startedAt: now,
        updatedAt: now,
        completedAt: null,
      },
    },
  ];
};

const readChildren = (olderRun: RunId, rootThreadSession = ROOT) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    const { stateDir } = yield* ServerConfig.ServerConfig;
    const { profile } = yield* resolveAntigravityInstanceDirectories(stateDir, instanceId);
    yield* makeProfile({
      profile,
      steps: (logUri) => [
        [
          2,
          127,
          invokeStep({ callId: "x", launches: [LAUNCH], children: [{ id: CHILD, logUri }] }),
        ],
      ],
    });
    const sink = yield* EventSink.EventSinkV2;
    yield* sink.write({ events: seedEvents(now, olderRun, rootThreadSession) });
    const query = yield* NativeChildWorkQuery.NativeChildWorkQuery;
    return (yield* query.getNativeChildWork({ threadId: childThreadId })).children;
  }).pipe(
    Effect.provide(
      NativeChildWorkQuery.layer.pipe(
        Layer.provideMerge(
          ProviderReplayHarness.layerWithRegistry(
            { name: "native-child-work" },
            ProviderAdapterRegistry.layerFromAdapters([]),
            { runEffectWorker: false },
          ),
        ),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  );

it.effect("weighs only batches from the same agent session", () =>
  Effect.gen(function* () {
    const fromOtherSession = yield* readChildren(runOtherId);
    expect(fromOtherSession.map((child) => child.conversationId)).toEqual([CHILD]);
    // An earlier run in the same session may own the only record.
    expect(yield* readChildren(runRootEarlierId)).toEqual([]);
    // After a rollback, kept batches still read the session they ran in.
    const rolledBack = "1a7f8b0c-3c55-4c1e-9a43-5d0e2b6f9c11";
    expect(
      (yield* readChildren(runOtherId, rolledBack)).map((child) => child.conversationId),
    ).toEqual([CHILD]);
    expect(yield* readChildren(runRootEarlierId, rolledBack)).toEqual([]);
  }),
);
