import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CheckpointRef,
  CheckpointScopeId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import { isCheckpointRestoreIsolated } from "./CheckpointRestoreSafety.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { layerNoTaskFolders } from "./ProviderTurnStartService.testkit.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

it.effect.each([
  "nested",
  "ancestor",
  "provider",
  "sibling",
  "shared-provider",
  "conversation",
] as const)("preserves overlapping workspace files, owner=%s", (owner) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const now = yield* DateTime.now;
    const parent = yield* fs.makeTempDirectoryScoped({ prefix: "t3-v2-restore-" });
    const cwd = path.join(parent, "worktree");
    const nested = path.join(cwd, "nested");
    const sibling = path.join(parent, "worktree2");
    yield* fs.makeDirectory(nested, { recursive: true });
    yield* fs.makeDirectory(sibling);
    const otherFile = path.join(nested, "other-thread.txt");
    yield* fs.writeFileString(otherFile, "other thread's uncommitted work");
    const threadId = ThreadId.make("restore-current");
    const otherId = ThreadId.make("restore-other");
    const projectId = ProjectId.make("restore-project");
    const providerThreadId = ProviderThreadId.make("restore-provider");
    const otherProviderThreadId = ProviderThreadId.make("restore-other-provider");
    const providerSessionId = ProviderSessionId.make("restore-session");
    const otherSessionId = ProviderSessionId.make("restore-other-session");
    const instanceId = ProviderInstanceId.make("codex");
    const driver = ProviderDriverKind.make("codex");
    const modelSelection = { instanceId, model: "test" };
    const checkpointId = CheckpointId.make("restore-checkpoint");
    const scopeId = CheckpointScopeId.make("restore-scope");
    const laterRunId = RunId.make("later-run");
    const rootNodeId = NodeId.make("restore-root-node");
    const calls: string[] = [];
    const otherWorktreePath =
      owner === "ancestor" || owner === "conversation"
        ? parent
        : owner === "nested"
          ? nested
          : sibling;

    const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
    const layerSqlite = SqlitePersistence.layerMemory;
    const layerConfig = ServerConfig.layerTest(parent, { prefix: "t3-restore-safety-" }).pipe(
      Layer.provide(layerNode),
    );
    const layerGit = GitVcsDriver.layer.pipe(
      Layer.provideMerge(layerConfig),
      Layer.provideMerge(layerNode),
    );
    const layerVcsDriverRegistry = VcsDriverRegistry.layer.pipe(
      Layer.provide(VcsProcess.layer.pipe(Layer.provide(layerNode))),
      Layer.provide(layerConfig),
      Layer.provide(layerNode),
    );
    const layerWorkflow = GitWorkflowService.layerGitOnly.pipe(
      Layer.provide(layerGit),
      Layer.provide(layerVcsDriverRegistry),
      Layer.provide(layerNode),
    );
    const layerProjects = ProjectStore.layer.pipe(Layer.provide(layerSqlite));
    const layerProjections = ProjectionStore.layer.pipe(
      Layer.provide(NodeCrypto.layer),
      Layer.provideMerge(layerSqlite),
    );
    const layerEventSink = EventSink.layer.pipe(
      Layer.provide(EventStore.layer),
      Layer.provide(layerProjections),
      Layer.provide(layerSqlite),
    );
    const layerCheckpoints = CheckpointService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          IdAllocator.layer,
          layerNode,
          WorkspaceFolders.layerEmpty,
          CheckpointStore.layerTestWith({
            isGitRepository: () => Effect.succeed(true),
            hasCheckpointRef: () => Effect.succeed(true),
            deleteCheckpointRefs: () => Effect.void,
            restoreCheckpoint: () =>
              Effect.gen(function* () {
                calls.push("files");
                yield* fs.remove(otherFile).pipe(Effect.orDie);
                return true;
              }),
          }),
        ),
      ),
    );
    const rollbackAdapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
      instanceId,
      driver,
      getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
      openSession: (openInput) =>
        Effect.succeed({
          instanceId,
          driver,
          providerSessionId: openInput.providerSessionId,
          providerSession: {
            id: openInput.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd: openInput.runtimePolicy.cwd ?? cwd,
            model: openInput.modelSelection.model,
            capabilities: CodexProviderCapabilitiesV2,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.never,
          ensureThread: () => Effect.die("unused ensureThread"),
          resumeThread: () => Effect.die("unused resumeThread"),
          startTurn: () => Effect.die("unused startTurn"),
          interruptTurn: () => Effect.void,
          steerTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.void,
          readThreadSnapshot: () => Effect.die("unused readThreadSnapshot"),
          rollbackThread: (input) =>
            Effect.sync(() => {
              calls.push("provider");
              return {
                providerThread: input.providerThread,
                turns: [],
                messages: [],
                runtimeRequests: [],
              };
            }),
          forkThread: () => Effect.die("unused forkThread"),
        }),
    };
    const layerSessionRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "restore-safety-sessions" },
      ProviderAdapterRegistry.layerFromAdapters([rollbackAdapter]),
      {
        databaseLayer: layerSqlite,
        runEffectWorker: false,
      },
    );
    const layerRuntimePolicy = Layer.succeed(RuntimePolicy.RuntimePolicyV2, {
      resolve: (input) =>
        Effect.succeed({
          runtimeMode: input.thread.runtimeMode,
          interactionMode: input.thread.interactionMode,
          cwd: input.thread.worktreePath ?? parent,
        }),
    });
    const layerTest = Layer.mergeAll(
      layerProjects,
      layerProjections,
      Layer.fresh(CheckpointRollbackService.layer).pipe(
        Layer.provide(
          Layer.mergeAll(
            layerSessionRuntime,
            layerNode,
            layerConfig,
            ServerSettings.layerTest(),
            ThreadCommandExecutor.layer,
            IdAllocator.layer,
            layerNoTaskFolders,
            layerWorkflow,
            layerProjects,
            layerProjections,
            layerCheckpoints,
            layerEventSink,
            layerRuntimePolicy,
          ),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const projects = yield* ProjectStore.ProjectStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const service = yield* CheckpointRollbackService.CheckpointRollbackServiceV2;

      yield* projects.apply({
        sequence: 1,
        eventId: EventId.make("event:restore:project-created"),
        aggregateKind: "project",
        aggregateId: projectId,
        occurredAt: DateTime.formatIso(now),
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
        type: "project.created",
        payload: {
          projectId,
          title: "Restore",
          workspaceRoot: parent,
          defaultModelSelection: null,
          scripts: [],
          trackedFolders: [],
          createdAt: DateTime.formatIso(now),
          updatedAt: DateTime.formatIso(now),
        },
      });
      yield* projections.apply({
        id: EventId.make("event:restore:thread"),
        type: "thread.created",
        threadId,
        occurredAt: now,
        payload: {
          id: threadId,
          createdBy: "user",
          creationSource: "web",
          projectId,
          title: "Restore current",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          activeProviderThreadId: providerThreadId,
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
      });
      yield* projections.apply({
        id: EventId.make("event:restore:provider-thread"),
        type: "provider-thread.updated",
        threadId,
        driver,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          id: providerThreadId,
          driver,
          providerInstanceId: instanceId,
          providerSessionId,
          appThreadId: threadId,
          ownerNodeId: null,
          nativeThreadRef: { driver, nativeId: "restore-native-thread", strength: "strong" },
          nativeConversationHeadRef: null,
          status: "idle",
          firstRunOrdinal: 1,
          lastRunOrdinal: 1,
          handoffIds: [],
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:restore:scope"),
        type: "checkpoint-scope.created",
        threadId,
        runId: laterRunId,
        nodeId: rootNodeId,
        occurredAt: now,
        payload: {
          id: scopeId,
          threadId,
          runId: laterRunId,
          nodeId: rootNodeId,
          parentScopeId: null,
          providerThreadId,
          kind: "root_run",
          ordinalWithinParent: 0,
          advancesAppRunCount: true,
          cwd,
          createdAt: now,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:restore:checkpoint"),
        type: "checkpoint.captured",
        threadId,
        nodeId: rootNodeId,
        driver,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          id: checkpointId,
          threadId,
          scopeId,
          runId: null,
          nodeId: rootNodeId,
          parentCheckpointId: null,
          ordinalWithinScope: 0,
          appRunOrdinal: null,
          ref: CheckpointRef.make("restore-checkpoint-ref"),
          status: "ready",
          files: [],
          capturedAt: now,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:restore:later-run"),
        type: "run.updated",
        threadId,
        runId: laterRunId,
        nodeId: rootNodeId,
        providerInstanceId: instanceId,
        occurredAt: now,
        payload: {
          id: laterRunId,
          threadId,
          ordinal: 1,
          providerInstanceId: instanceId,
          modelSelection,
          providerThreadId,
          userMessageId: MessageId.make("restore-later-msg"),
          rootNodeId: null,
          activeAttemptId: null,
          status: "completed",
          requestedAt: now,
          startedAt: now,
          completedAt: now,
          checkpointId: null,
          contextHandoffId: null,
        },
      });
      yield* projections.apply({
        id: EventId.make("event:restore:other-thread"),
        type: "thread.created",
        threadId: otherId,
        occurredAt: now,
        payload: {
          id: otherId,
          createdBy: "user",
          creationSource: "web",
          projectId,
          title: "Restore other",
          providerInstanceId: instanceId,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: otherWorktreePath,
          activeProviderThreadId:
            owner === "provider" || owner === "shared-provider" ? otherProviderThreadId : null,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: otherId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      });
      if (owner === "provider" || owner === "shared-provider") {
        yield* projections.apply({
          id: EventId.make("event:restore:other-session"),
          type: "provider-session.attached",
          threadId: otherId,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: otherSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "running",
            cwd: owner === "shared-provider" ? cwd : nested,
            model: "test",
            capabilities: {
              ...CodexProviderCapabilitiesV2,
              sessions: {
                ...CodexProviderCapabilitiesV2.sessions,
                supportsMultipleProviderThreadsPerSession: owner === "shared-provider",
              },
            },
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
        });
        yield* projections.apply({
          id: EventId.make("event:restore:other-provider-thread"),
          type: "provider-thread.updated",
          threadId: otherId,
          driver,
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: otherProviderThreadId,
            driver,
            providerInstanceId: instanceId,
            providerSessionId: otherSessionId,
            appThreadId: otherId,
            ownerNodeId: null,
            nativeThreadRef: null,
            nativeConversationHeadRef: null,
            status: "idle",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: now,
            updatedAt: now,
          },
        });
      }

      const restoreFiles = owner !== "conversation";
      const rejected = !["sibling", "shared-provider", "conversation"].includes(owner);
      if (rejected) {
        const error = yield* service
          .execute({ threadId, providerThreadId, checkpointId, scopeId, restoreFiles })
          .pipe(Effect.flip);
        assert.equal(error.reason, "shared-workspace");
        assert.deepEqual(calls, []);
        assert.equal(yield* fs.readFileString(otherFile), "other thread's uncommitted work");
      } else {
        yield* service.execute({ threadId, providerThreadId, checkpointId, scopeId, restoreFiles });
        assert.deepEqual(calls, restoreFiles ? ["provider", "files"] : ["provider"]);
        assert.equal(yield* fs.exists(otherFile), !restoreFiles);
      }
    }).pipe(Effect.provide(layerTest));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("lets rollback recreate a worktree storage cleanup removed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-v2-restore-removed-" });
    const worktreePath = path.join(parent, "worktree");
    const isolated = yield* isCheckpointRestoreIsolated(
      { id: ThreadId.make("restore-removed"), worktreePath },
      { cwd: worktreePath },
      null,
      {
        fileSystem,
        path,
        projections: {
          getShellSnapshot: () => Effect.succeed({ threads: [], archivedThreads: [] }),
        } as never,
        projects: {} as never,
      },
    );
    assert.isTrue(isolated);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("counts a task folder's repository worktrees as part of what a restore changes", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const parent = yield* fileSystem.realPath(
      yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-v2-restore-task-folder-" }),
    );
    // The worktrees directory is reached through a symlink; the other thread holds the real path.
    const real = path.join(parent, "real", "task");
    const named = path.join(parent, "linked", "task");
    yield* fileSystem.makeDirectory(path.join(real, "shop"), { recursive: true });
    yield* fileSystem.makeDirectory(path.join(real, "web"));
    yield* fileSystem.symlink(path.join(parent, "real"), path.join(parent, "linked"));
    const worktreePath = path.join(named, "shop");
    const other = {
      id: ThreadId.make("restore-task-folder-other"),
      projectId: ProjectId.make("restore-project"),
      deletedAt: null,
      worktreePath: path.join(real, "web"),
      activeRunId: null,
      lineage: {},
    };
    const isolated = (repositories: ReadonlyArray<string>) =>
      isCheckpointRestoreIsolated(
        { id: ThreadId.make("restore-task-folder"), worktreePath },
        { cwd: path.join(real, "shop") },
        {
          repositories: repositories.map((folder) => ({
            repositoryPath: "/tracked/web",
            worktreePath: folder,
            name: "web",
          })),
        },
        {
          fileSystem,
          path,
          projections: {
            getShellSnapshot: () => Effect.succeed({ threads: [other], archivedThreads: [] }),
            getCheckpointContext: () => Effect.succeed({ checkpointScopes: [] }),
            getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
          } as never,
          projects: {} as never,
        },
      );

    assert.isTrue(yield* isolated([]));
    assert.isFalse(yield* isolated([path.join(named, "web")]));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect.each([
  { sideChat: "answering questions", running: false, toolItems: 0, isolated: true },
  { sideChat: "running", running: true, toolItems: 0, isolated: false },
  { sideChat: "after running tools", running: false, toolItems: 1, isolated: false },
] as const)(
  "a side chat $sideChat shares the parent's worktree: $isolated",
  ({ running, toolItems, isolated }) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const worktreePath = yield* fileSystem.makeTempDirectoryScoped({
        prefix: "t3-v2-restore-side-chat-",
      });
      const parentId = ThreadId.make("restore-side-chat-parent");
      const sideChat = {
        id: ThreadId.make("restore-side-chat"),
        projectId: ProjectId.make("restore-project"),
        deletedAt: null,
        worktreePath,
        activeRunId: running ? "side-chat-run" : null,
        lineage: {
          parentThreadId: parentId,
          relationshipToParent: "fork",
          rootThreadId: parentId,
          sideChat: true,
        },
      };
      const result = yield* isCheckpointRestoreIsolated(
        { id: parentId, worktreePath },
        { cwd: worktreePath },
        null,
        {
          fileSystem,
          path,
          projections: {
            getShellSnapshot: () => Effect.succeed({ threads: [sideChat], archivedThreads: [] }),
            getThreadRecords: () =>
              Effect.succeed({
                turnItems: Array.from({ length: toolItems }, () => ({ type: "command_execution" })),
              }),
            getCheckpointContext: () => Effect.succeed({ checkpointScopes: [] }),
            getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
          } as never,
          projects: {} as never,
        },
      );
      assert.equal(result, isolated);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect.each([
  { name: "completed child", isolated: true },
  { name: "completed native child", isolated: true },
  { name: "interrupted native child", isolated: true },
  { name: "native child with failed task", isolated: false },
  { name: "cancelled child", isolated: true },
  { name: "interrupted child with running file change", isolated: false },
  { name: "native child with running tool", isolated: false },
  { name: "native child with provider background task", isolated: false },
  { name: "native child with parent background task", isolated: false },
  { name: "native child with another provider parent task", isolated: true },
  { name: "native child grandchild with root background task", isolated: false },
  { name: "missing task record", isolated: false },
  { name: "task belongs to another child", isolated: false },
  { name: "completed child with pending task", isolated: false },
  { name: "grandchild through fork", isolated: false },
  { name: "completed grandchild", isolated: true },
  { name: "unrelated child", isolated: false },
  { name: "running child", isolated: false },
  { name: "held queue", isolated: false },
  { name: "failed child", isolated: false },
  { name: "cyclic ancestry", isolated: false },
] as const)("parent file restore with $name: $isolated", ({ name, isolated }) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const worktreePath = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-restore-child-" });
    const parentId = ThreadId.make("restore-parent");
    const childId = ThreadId.make("restore-child");
    const ancestorId = ThreadId.make("restore-ancestor");
    const child = {
      id: childId,
      projectId: ProjectId.make("restore-project"),
      deletedAt: null,
      worktreePath,
      activeRunId: name === "running child" ? "child-run" : null,
      activityRunStatus: null,
      latestRunId: name.includes("native child") ? null : "child-run",
      creationSource: name.includes("native child") ? "provider" : "user",
      forkedFrom: { type: "node", nodeId: "child-task" },
      status: name.includes("native child")
        ? "idle"
        : name === "running child"
          ? "running"
          : name === "failed child"
            ? "failed"
            : name === "interrupted child with running file change"
              ? "interrupted"
              : name === "cancelled child"
                ? "cancelled"
                : "completed",
      pendingRuntimeRequest: null,
      pendingBackgroundTasks: [],
      lineage: {
        parentThreadId:
          name === "completed grandchild" ||
          name === "native child grandchild with root background task" ||
          name === "grandchild through fork" ||
          name === "cyclic ancestry"
            ? ancestorId
            : name === "unrelated child"
              ? ThreadId.make("another-parent")
              : parentId,
        relationshipToParent: "subagent",
        rootThreadId: parentId,
      },
    };
    const ancestor = {
      ...child,
      id: ancestorId,
      forkedFrom: { type: "node", nodeId: "ancestor-task" },
      lineage: {
        ...child.lineage,
        relationshipToParent: name === "grandchild through fork" ? "fork" : "subagent",
        parentThreadId: name === "cyclic ancestry" ? childId : parentId,
      },
    };
    const children =
      name === "completed grandchild" ||
      name === "native child grandchild with root background task" ||
      name === "grandchild through fork" ||
      name === "cyclic ancestry"
        ? [child, ancestor]
        : [child];
    const projections = {
      getShellSnapshot: () =>
        Effect.succeed({
          threads: children,
          archivedThreads: [],
        }),
      getCheckpointContext: () =>
        Effect.succeed({
          checkpointScopes: [],
          runs: name === "held queue" ? [{ status: "queued" }] : [],
        }),
      getThreadProviderContext: () => Effect.succeed({ providerSessions: [] }),
      getThreadRecords: (
        _threadId: unknown,
        _fields: readonly string[],
        filter: { subagentIds?: string[]; turnItemStatuses?: string[] } = {},
      ) =>
        Effect.succeed({
          providerThreads:
            _threadId === parentId &&
            (name.includes("parent") ||
              name === "native child grandchild with root background task") &&
            name.includes("native child")
              ? [
                  {
                    providerInstanceId:
                      name === "native child with another provider parent task"
                        ? "other-provider"
                        : "claude",
                    status: "idle",
                    pendingBackgroundTasks: [{ taskId: "background", kind: "command" }],
                  },
                ]
              : name === "native child with provider background task"
                ? [{ status: "idle", pendingBackgroundTasks: [{ taskId: "background" }] }]
                : [],
          turnItems:
            filter.turnItemStatuses === undefined
              ? []
              : name === "native child with running tool"
                ? [{ type: "command_execution", status: "running" }]
                : name === "interrupted child with running file change"
                  ? [{ type: "file_change", status: "running" }]
                  : [],
          subagents:
            name === "missing task record"
              ? []
              : [
                  {
                    id: filter.subagentIds?.[0],
                    providerInstanceId: "claude",
                    nativeTaskRef: { nativeId: "native-task" },
                    childThreadId:
                      name === "task belongs to another child"
                        ? "another-child"
                        : filter.subagentIds?.[0] === "ancestor-task"
                          ? ancestorId
                          : childId,
                    origin: name.includes("native child") ? "provider_native" : "app_owned",
                    status:
                      name === "completed child with pending task"
                        ? "running"
                        : name.startsWith("interrupted")
                          ? "interrupted"
                          : name === "cancelled child"
                            ? "cancelled"
                            : name === "native child with failed task"
                              ? "failed"
                              : "completed",
                  },
                ],
        }),
    };
    const result = yield* isCheckpointRestoreIsolated(
      { id: parentId, worktreePath },
      { cwd: worktreePath },
      null,
      { fileSystem, path, projections: projections as never, projects: {} as never },
    );
    assert.equal(result, isolated);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
