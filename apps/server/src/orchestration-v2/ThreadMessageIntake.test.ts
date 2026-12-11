import * as DocumentText from "../provider/DocumentText.ts";
// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { expect, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  CommandId,
  EventId,
  GuestMessageId,
  GuestShareId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Command,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import {
  createAttachmentId,
  createPendingAttachmentId,
  resolveAttachmentPath,
} from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";

const driver = ProviderDriverKind.make("codex");
const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.4" };
const projectId = ProjectId.make("project:intake");

const stubCodexAdapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("ThreadMessageIntake test does not execute provider turns"),
};

const layerIntakeRuntime = (name: string) => {
  const layerDb = SqlitePersistence.layerMemory;
  return ProviderReplayHarness.layerWithRegistry(
    { name },
    ProviderAdapterRegistry.layerFromAdapters([stubCodexAdapter]),
    {
      databaseLayer: layerDb,
      runEffectWorker: false,
    },
  ).pipe(
    Layer.provideMerge(layerDb),
    Layer.provideMerge(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
  );
};

const dispatchCommand = (command: OrchestrationV2Command, sender = { managesProviders: true }) =>
  ThreadMessageIntake.dispatchCommand(command, sender);

const seedPendingQuestionThread = Effect.fn("seedPendingQuestionThread")(function* (input: {
  readonly threadId: ThreadId;
  readonly requestId: RuntimeRequestId;
}) {
  const now = yield* DateTime.now;
  const sink = yield* EventSink.EventSinkV2;
  const providerThreadId = ProviderThreadId.make(`pt:${input.threadId}`);
  const providerSessionId = ProviderSessionId.make(`ps:${input.threadId}`);
  const providerTurnId = ProviderTurnId.make(`turn:${input.threadId}`);
  const runId = RunId.make(`run:${input.threadId}`);
  const attemptId = RunAttemptId.make(`attempt:${input.threadId}`);
  const nodeId = NodeId.make(`node:${input.threadId}`);

  yield* sink.write({
    events: [
      {
        id: EventId.make(`seed:${input.threadId}:thread`),
        type: "thread.created",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: input.threadId,
          projectId,
          title: "Question thread",
          createdBy: "user",
          creationSource: "web",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: "/workspace",
          activeProviderThreadId: providerThreadId,
          lineage: {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: input.threadId,
          },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:session`),
        type: "provider-session.attached",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: providerSessionId,
          driver,
          providerInstanceId: instanceId,
          status: "ready",
          cwd: process.cwd(),
          model: modelSelection.model,
          capabilities: CodexProviderCapabilitiesV2,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:pt`),
        type: "provider-thread.updated",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: providerThreadId,
          driver,
          providerInstanceId: instanceId,
          providerSessionId,
          appThreadId: input.threadId,
          ownerNodeId: null,
          nativeThreadRef: { driver, nativeId: `native:${input.threadId}`, strength: "strong" },
          nativeConversationHeadRef: null,
          status: "active",
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:run`),
        type: "run.created",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: runId,
          threadId: input.threadId,
          ordinal: 1,
          providerInstanceId: instanceId,
          modelSelection,
          providerThreadId,
          userMessageId: MessageId.make(`msg:${input.threadId}`),
          rootNodeId: nodeId,
          activeAttemptId: attemptId,
          status: "running",
          requestedAt: now,
          startedAt: now,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:attempt`),
        type: "run-attempt.created",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: attemptId,
          runId,
          attemptOrdinal: 1,
          rootNodeId: nodeId,
          providerInstanceId: instanceId,
          providerThreadId,
          providerTurnId,
          reason: "initial",
          status: "running",
          startedAt: now,
          completedAt: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:turn`),
        type: "provider-turn.updated",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: providerTurnId,
          providerThreadId,
          nodeId,
          runAttemptId: attemptId,
          nativeTurnRef: { driver, nativeId: `nt:${input.threadId}`, strength: "strong" },
          ordinal: 1,
          status: "running",
          startedAt: now,
          completedAt: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:request`),
        type: "runtime-request.updated",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: input.requestId,
          nodeId,
          providerTurnId,
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "live", providerSessionId },
          createdAt: now,
          resolvedAt: null,
        },
      },
      {
        id: EventId.make(`seed:${input.threadId}:item`),
        type: "turn-item.updated",
        threadId: input.threadId,
        occurredAt: now,
        payload: {
          id: TurnItemId.make(`item:${input.threadId}`),
          threadId: input.threadId,
          runId,
          nodeId,
          parentItemId: null,
          providerThreadId,
          providerTurnId,
          nativeItemRef: null,
          ordinal: 1,
          type: "user_input_request",
          requestId: input.requestId,
          questions: [
            {
              id: "q",
              header: "Pick one",
              question: "Which option?",
              options: [{ label: "Selected option", description: "Option 1" }],
            },
          ],
          status: "waiting",
          title: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
        },
      },
    ],
  });
});

it.effect("claims question uploads and passes readable paths through the V2 request command", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread-answer");
    const requestId = RuntimeRequestId.make("request-1");
    yield* seedPendingQuestionThread({ threadId, requestId });

    const id = ChatAttachmentId.make(createPendingAttachmentId()!);
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${id}.png`),
      new Uint8Array([1, 2, 3]),
    );
    yield* dispatchCommand({
      type: "runtime-request.respond",
      commandId: CommandId.make("answer-1"),
      threadId,
      requestId,
      answers: { q: ["Selected option"] },
      attachmentsByQuestionId: {
        q: [{ type: "image", id, name: "screen.png", mimeType: "image/png", sizeBytes: 3 }],
      },
    });

    const projection = yield* projections.getThreadProjection(threadId);
    const resolvedItem = projection.turnItems.find(
      (item) => item.type === "user_input_request" && item.requestId === requestId,
    );
    expect(resolvedItem?.type).toBe("user_input_request");
    if (resolvedItem?.type !== "user_input_request") return;
    const attachment = resolvedItem.questionAnswer?.attachmentsByQuestionId.q?.[0];
    expect(attachment).toBeDefined();
    const path = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: attachment!,
    });
    expect(path).not.toBeNull();
    expect(NodeFS.readFileSync(path!)).toEqual(Buffer.from([1, 2, 3]));
    expect(resolvedItem.questionAnswer?.answers.q).toEqual([
      "Selected option",
      `Attached image "screen.png": ${JSON.stringify(path)}`,
    ]);
  }).pipe(Effect.provide(layerIntakeRuntime("intake-question-claims"))),
);

it.effect("retains claimed copies when dispatch failure may have been accepted", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("thread-ambiguous");
    const requestId = RuntimeRequestId.make("request-ambiguous");
    yield* seedPendingQuestionThread({ threadId, requestId });

    // Cause the commit write to fail ambiguously after intake claims the pending attachment.
    yield* sql`
      CREATE TRIGGER fail_intake_commit
      BEFORE INSERT ON orchestration_events
      BEGIN
        SELECT RAISE(ABORT, 'simulated ambiguous commit error');
      END
    `;

    const pendingId = ChatAttachmentId.make(createPendingAttachmentId()!);
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${pendingId}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const result = yield* dispatchCommand({
      type: "runtime-request.respond",
      commandId: CommandId.make("answer-ambiguous"),
      threadId,
      requestId,
      answers: { q: ["one"] },
      attachmentsByQuestionId: {
        q: [
          {
            type: "image",
            id: pendingId,
            name: "screen.png",
            mimeType: "image/png",
            sizeBytes: 3,
          },
        ],
      },
    }).pipe(Effect.result);
    expect(result._tag).toBe("Failure");
    const threadFiles = NodeFS.readdirSync(config.attachmentsDir).filter((entry) =>
      entry.startsWith("thread-ambiguous-"),
    );
    expect(threadFiles).toHaveLength(1);
    expect(NodeFS.existsSync(NodePath.join(config.attachmentsDir, `${pendingId}.png`))).toBe(true);
  }).pipe(Effect.provide(layerIntakeRuntime("intake-ambiguous-failure"))),
);

it.effect("sends a guest message with the guest's files, never ones the client names", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread-guest");
    const guestFile = {
      type: "image" as const,
      id: ChatAttachmentId.make(createAttachmentId(threadId)!),
      name: "screen.png",
      mimeType: "image/png",
      sizeBytes: 3,
    };
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${guestFile.id}.png`),
      new Uint8Array([1, 2, 3]),
    );
    const guestMessageId = GuestMessageId.make("guest-message:files");
    yield* sink.write({
      events: [
        {
          id: EventId.make("seed:guest-thread"),
          type: "thread.created",
          threadId,
          occurredAt: now,
          payload: {
            id: threadId,
            projectId,
            title: "Guest thread",
            createdBy: "user",
            creationSource: "web",
            providerInstanceId: instanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: "/workspace",
            activeProviderThreadId: null,
            guestShare: {
              id: GuestShareId.make("guest-share:1"),
              host: "share.t3.codes",
              createdAt: DateTime.formatIso(now),
              expiresAt: DateTime.formatIso(DateTime.add(now, { hours: 24 })),
              guestName: "Guest",
              messages: [
                {
                  id: guestMessageId,
                  text: "Look at this",
                  attachments: [guestFile],
                  status: "pending",
                  submittedAt: DateTime.formatIso(now),
                },
              ],
            },
            lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
      ],
    });

    const messageId = MessageId.make("message-guest");
    yield* dispatchCommand({
      type: "message.dispatch",
      commandId: CommandId.make("send-guest-message"),
      threadId,
      messageId,
      guestMessageId,
      text: "",
      attachments: [{ ...guestFile, id: ChatAttachmentId.make("thread-guest-owner-file") }],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });

    const messages = yield* projections.getMessagesById(threadId, [messageId]);
    expect(messages.get(messageId)?.attachments).toEqual([guestFile]);
  }).pipe(Effect.provide(layerIntakeRuntime("intake-guest-files"))),
);

it.effect("a queued /logout edit without provider management must keep an attachment", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const threadId = ThreadId.make("thread-sign-out-edit");
    const image = {
      type: "image" as const,
      id: ChatAttachmentId.make(createAttachmentId(threadId)!),
      name: "shot.png",
      mimeType: "image/png",
      sizeBytes: 3,
    };
    NodeFS.writeFileSync(
      NodePath.join(config.attachmentsDir, `${image.id}.png`),
      new Uint8Array([1, 2, 3]),
    );

    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create:sign-out-edit"),
      threadId,
      projectId,
      title: "Sign out edit",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: "/workspace",
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:started"),
      threadId,
      messageId: MessageId.make("msg:started"),
      text: "First active run",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:attached"),
      threadId,
      messageId: MessageId.make("msg:attached"),
      text: "Queued with file",
      attachments: [image],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("send:bare"),
      threadId,
      messageId: MessageId.make("msg:bare"),
      text: "Queued without file",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });

    const initial = yield* projections.getThreadProjection(threadId);
    const startedRun = initial.runs.find((run) => run.userMessageId === "msg:started")!;
    const attachedRun = initial.runs.find((run) => run.userMessageId === "msg:attached")!;
    const bareRun = initial.runs.find((run) => run.userMessageId === "msg:bare")!;

    // The edit omits `attachments`, as an older client's does, so the queued ones stay.
    const edit = (runId: RunId, commandId: string, managesProviders: boolean) =>
      dispatchCommand(
        {
          type: "queued-run.edit",
          commandId: CommandId.make(commandId),
          threadId,
          runId,
          text: " /LOGOUT ",
        },
        { managesProviders },
      );

    expect((yield* edit(bareRun.id, "edit-bare-false", false).pipe(Effect.flip))._tag).toBe(
      "EnvironmentAuthorizationError",
    );
    expect((yield* edit(startedRun.id, "edit-started-false", false).pipe(Effect.flip))._tag).toBe(
      "EnvironmentAuthorizationError",
    );

    yield* edit(attachedRun.id, "edit-attached-false", false);
    const attachedMsg = (yield* projections.getMessagesById(threadId, [
      attachedRun.userMessageId,
    ])).get(attachedRun.userMessageId);
    expect(attachedMsg?.text).toBe(" /LOGOUT ");
    expect(attachedMsg?.attachments).toEqual([image]);

    yield* edit(bareRun.id, "edit-bare-true", true);
    const bareMsg = (yield* projections.getMessagesById(threadId, [bareRun.userMessageId])).get(
      bareRun.userMessageId,
    );
    expect(bareMsg?.text).toBe(" /LOGOUT ");
    expect(bareMsg?.attachments).toEqual([]);

    // A retry of an accepted edit reaches its receipt after its run left the queue.
    yield* orchestrator.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make("cancel:attached"),
      threadId,
      runId: attachedRun.id,
    });
    yield* edit(attachedRun.id, "edit-attached-false", false);
  }).pipe(Effect.provide(layerIntakeRuntime("intake-logout-edit"))),
);
