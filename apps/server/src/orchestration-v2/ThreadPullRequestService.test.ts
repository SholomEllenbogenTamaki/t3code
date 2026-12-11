import {
  CheckpointScopeId,
  EventId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  ProviderThreadId,
  SourceControlProviderKind,
  ThreadId,
  type OrchestrationProjectShell,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  type RepositoryIdentity,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as GitManager from "../git/GitManager.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as ServerActivation from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadPullRequestService from "./ThreadPullRequestService.ts";

describe("ThreadPullRequestServiceV2 reads", () => {
  const NOW = DateTime.makeUnsafe("2026-09-20T00:00:00.000Z");
  const ACME_IDENTITY: RepositoryIdentity = {
    canonicalKey: "github.com/acme/project",
    locator: {
      source: "git-remote",
      remoteName: "origin",
      remoteUrl: "git@github.com:acme/project.git",
    },
    provider: SourceControlProviderKind.make("github"),
    owner: "acme",
    name: "project",
  };

  const threadShell = (id: string): OrchestrationV2ThreadShell => {
    const threadId = ThreadId.make(id);
    return {
      id: threadId,
      projectId: ProjectId.make("project-1"),
      title: id,
      providerInstanceId: ProviderInstanceId.make("codex"),
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdBy: "user",
      creationSource: "web",
      activeRunId: null,
      latestRunId: null,
      status: "idle",
      pendingRuntimeRequest: null,
      latestVisibleMessage: null,
      latestUserMessageAt: null,
      hasActionableProposedPlan: false,
      itemCount: 0,
      visibleItemCount: 0,
      createdAt: NOW,
      updatedAt: NOW,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    };
  };

  const makeDependencies = (options: {
    readonly projects?: ReadonlyArray<OrchestrationProjectShell>;
    readonly threads?: ReadonlyArray<OrchestrationV2ThreadShell>;
    readonly extraEvents?: ReadonlyArray<OrchestrationV2DomainEvent>;
    readonly onSeed?: (sql: SqlClient.SqlClient) => Effect.Effect<void>;
    readonly streamDomainEvents?: Stream.Stream<OrchestrationV2DomainEvent>;
    readonly onSnapshotRead?: (
      snapshot: Effect.Success<
        ReturnType<Orchestrator.OrchestratorV2Shape["getPullRequestSnapshot"]>
      >,
    ) => Effect.Effect<void>;
    readonly dispatchMode?: "real" | "record-only";
    readonly dispatched?: Array<OrchestrationV2ServerCommand>;
    readonly gitManager?: Partial<GitManager.GitManager["Service"]>;
    readonly pullRequestService?: Partial<PullRequestService.PullRequestService["Service"]>;
    readonly repositoryIdentity?: RepositoryIdentity | null;
    readonly backgroundPolicy?: Partial<BackgroundPolicy.BackgroundPolicy["Service"]>;
    readonly activation?: Effect.Effect<void>;
    readonly fileSystem?: Layer.Layer<FileSystem.FileSystem>;
  }) => {
    const layerDatabase = SqlitePersistence.layerMemory;
    const layerProjects = ProjectStore.layer.pipe(Layer.provide(layerDatabase));
    const layerCore = ProviderReplayHarness.layerWithRegistry(
      { name: "thread-pr-service" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer: layerDatabase, runEffectWorker: false },
    );

    const layerSeededCore = Layer.effectDiscard(
      Effect.gen(function* () {
        const projectStore = yield* ProjectStore.ProjectStoreV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const sql = yield* SqlClient.SqlClient;
        for (const [index, project] of (options.projects ?? []).entries()) {
          yield* projectStore
            .apply({
              sequence: index + 1,
              eventId: EventId.make(`seed:project:${project.id}`),
              aggregateKind: "project",
              aggregateId: project.id,
              occurredAt: project.createdAt,
              commandId: null,
              causationEventId: null,
              correlationId: null,
              metadata: {},
              type: "project.created",
              payload: {
                projectId: project.id,
                title: project.title,
                workspaceRoot: project.workspaceRoot,
                defaultModelSelection: project.defaultModelSelection,
                scripts: project.scripts,
                ...(project.trackedFolders === undefined
                  ? {}
                  : { trackedFolders: project.trackedFolders }),
                createdAt: project.createdAt,
                updatedAt: project.updatedAt,
              },
            })
            .pipe(Effect.orDie);
        }
        for (const thread of options.threads ?? []) {
          yield* projections
            .apply({
              id: EventId.make(`seed:thread:${thread.id}`),
              type: "thread.created",
              threadId: thread.id,
              occurredAt: thread.createdAt,
              payload: {
                ...thread,
                lastVisitedAt: thread.lastVisitedAt ?? null,
              },
            })
            .pipe(Effect.orDie);
        }
        for (const event of options.extraEvents ?? []) {
          yield* projections.apply(event).pipe(Effect.orDie);
        }
        if (options.onSeed !== undefined) {
          yield* options.onSeed(sql);
        }
      }),
    ).pipe(
      Layer.provideMerge(layerProjects),
      Layer.provideMerge(layerCore),
      Layer.provideMerge(layerDatabase),
    );

    const layerOrchestrator = Layer.effect(
      Orchestrator.OrchestratorV2,
      Effect.gen(function* () {
        const real = yield* Orchestrator.OrchestratorV2;
        return Orchestrator.OrchestratorV2.of({
          ...real,
          streamDomainEvents: options.streamDomainEvents ?? Stream.never,
          getPullRequestSnapshot: (readOptions) =>
            real
              .getPullRequestSnapshot(readOptions)
              .pipe(Effect.tap((snapshot) => options.onSnapshotRead?.(snapshot) ?? Effect.void)),
          dispatch: (command) => {
            options.dispatched?.push(command as OrchestrationV2ServerCommand);
            if (options.dispatchMode === "record-only") {
              return Effect.succeed({ sequence: 2, storedEvents: [] });
            }
            return real.dispatch(command);
          },
        });
      }),
    ).pipe(Layer.provide(layerSeededCore));

    return Layer.mergeAll(
      layerSeededCore,
      layerOrchestrator,
      GitManager.layerTestWith(options.gitManager),
      PullRequestService.layerTestWith(options.pullRequestService),
      RepositoryIdentityResolver.layerTestWith(() =>
        Effect.succeed(options.repositoryIdentity ?? null),
      ),
      BackgroundPolicy.layerTestWith(options.backgroundPolicy),
      Layer.succeed(ServerActivation.ServerActivation, options.activation ?? Effect.void),
      Layer.succeed(
        SecureRandom.SecureRandom,
        SecureRandom.make((size) => new Uint8Array(size).fill(1)),
      ),
      options.fileSystem ?? FileSystem.layerNoop({}),
      Path.layer,
    );
  };

  it.effect("does not sweep branch pull requests while no client is connected", () =>
    Effect.gen(function* () {
      // Polling active branches without a connected client wastes GitHub requests.
      const thread = { ...threadShell("idle-branch-thread"), branch: "feature/idle" };
      const project: OrchestrationProjectShell = {
        id: thread.projectId,
        title: "Project",
        workspaceRoot: "/workspace/project",
        defaultModelSelection: null,
        scripts: [],
        createdAt: "2026-08-01T00:00:00.000Z",
        updatedAt: "2026-08-01T00:00:00.000Z",
      };
      const activation = yield* Deferred.make<void>();
      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const turnLookup = yield* Deferred.make<void>();
      const lookups: Array<{ readonly refresh: boolean }> = [];
      const dependencies = makeDependencies({
        projects: [project],
        threads: [thread],
        streamDomainEvents: Stream.fromQueue(domainEvents),
        gitManager: {
          branchPullRequest: (_input, options) =>
            Effect.gen(function* () {
              const refresh = options?.refresh ?? false;
              lookups.push({ refresh });
              if (refresh) yield* Deferred.succeed(turnLookup, undefined);
              return null;
            }),
        },
        repositoryIdentity: ACME_IDENTITY,
        // No client holds an activity lease.
        backgroundPolicy: {
          shouldRunScopeWork: () => Effect.succeed(false),
          shouldRunOpportunisticWork: Effect.succeed(false),
        },
        activation: Deferred.await(activation),
      });
      yield* Effect.gen(function* () {
        const service = yield* ThreadPullRequestService.make;
        yield* service.start();
        yield* Deferred.succeed(activation, undefined);

        // A finished turn still discovers the pull request for its branch.
        yield* Queue.offer(domainEvents, {
          type: "checkpoint.captured",
          threadId: thread.id,
        } as OrchestrationV2DomainEvent);
        yield* Deferred.await(turnLookup);
        yield* service.drain;
        const lookupsBeforeIdle = lookups.length;

        yield* TestClock.adjust("10 minutes");
        yield* service.drain;

        expect(lookups.slice(lookupsBeforeIdle)).toEqual([]);
      }).pipe(Effect.provide(dependencies));
    }),
  );

  it.effect("refreshes linked-thread readers at most every 10s while activity reorders them", () =>
    Effect.gen(function* () {
      const link = {
        host: "github.com",
        repository: "acme/web",
        number: 7,
        url: "https://github.com/acme/web/pull/7",
        source: "agent",
      };
      const linked = (id: string) =>
        ({
          type: "thread.pull-request-synced",
          threadId: ThreadId.make(id),
          payload: { ...threadShell(id), pullRequests: [link] },
        }) as unknown as OrchestrationV2DomainEvent;
      const activity = (id: string, second: number) =>
        ({
          type: "message.updated",
          threadId: ThreadId.make(id),
          occurredAt: DateTime.makeUnsafe(`2026-09-20T00:00:${String(second).padStart(2, "0")}Z`),
        }) as unknown as OrchestrationV2DomainEvent;
      const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
      const notified = yield* Queue.unbounded<void>();
      const dependencies = makeDependencies({
        streamDomainEvents: Stream.fromQueue(domainEvents),
        pullRequestService: {
          notifyLinkedThreadsChanged: Queue.offer(notified, undefined).pipe(Effect.asVoid),
        },
        backgroundPolicy: {
          shouldRunOpportunisticWork: Effect.succeed(false),
        },
      });
      yield* Effect.gen(function* () {
        const service = yield* ThreadPullRequestService.make;
        yield* service.start();

        yield* Queue.offerAll(domainEvents, [linked("a"), linked("b"), activity("a", 1)]);
        yield* Queue.takeN(notified, 3);
        // Two turns on threads linked to one pull request swap its top thread on every event.
        yield* Queue.offerAll(
          domainEvents,
          Array.from({ length: 20 }, (_, index) => activity(index % 2 ? "a" : "b", index + 2)),
        );
        // A link change still refreshes at once, and marks the burst as processed.
        yield* Queue.offer(domainEvents, linked("c"));
        yield* Queue.take(notified);
        expect(yield* Queue.size(notified)).toBe(0);

        yield* TestClock.adjust("10 seconds");
        yield* Queue.take(notified);
        yield* TestClock.adjust("10 seconds");
        expect(yield* Queue.size(notified)).toBe(0);
      }).pipe(Effect.provide(dependencies));
    }),
  );

  it.effect.each([
    {
      worktree: "a linked worktree",
      existingPaths: ["/workspace/worktree", "/workspace/worktree/.git"],
      unreadablePaths: [],
      cwd: "/workspace/worktree",
    },
    {
      worktree: "a missing folder",
      existingPaths: [],
      unreadablePaths: [],
      cwd: "/workspace/project",
    },
  ] as const)(
    "looks up a branch whose worktree is $worktree in $cwd",
    ({ existingPaths, unreadablePaths, cwd }) =>
      Effect.gen(function* () {
        const thread = {
          ...threadShell("worktree-thread"),
          settledOverride: "settled" as const,
          settledAt: NOW,
          branch: "feature/worktree",
          worktreePath: "/workspace/worktree",
        };
        const project: OrchestrationProjectShell = {
          id: thread.projectId,
          title: "Project",
          workspaceRoot: "/workspace/project",
          defaultModelSelection: null,
          scripts: [],
          createdAt: "2026-08-01T00:00:00.000Z",
          updatedAt: "2026-08-01T00:00:00.000Z",
        };
        const activation = yield* Deferred.make<void>();
        const sweepStarted = yield* Deferred.make<void>();
        const lookupCwds: Array<string> = [];
        const dependencies = makeDependencies({
          projects: [project],
          threads: [thread],
          onSnapshotRead: () => Deferred.succeed(sweepStarted, undefined).pipe(Effect.asVoid),
          gitManager: {
            branchPullRequest: (input) =>
              Effect.sync(() => {
                lookupCwds.push(input.cwd);
                return null;
              }),
          },
          repositoryIdentity: ACME_IDENTITY,
          activation: Deferred.await(activation),
          fileSystem: FileSystem.layerNoop({
            exists: (path) =>
              unreadablePaths.some((entry) => entry === path)
                ? Effect.fail(
                    PlatformError.systemError({
                      _tag: "PermissionDenied",
                      module: "FileSystem",
                      method: "exists",
                      pathOrDescriptor: path,
                    }),
                  )
                : Effect.succeed(existingPaths.some((entry) => entry === path)),
          }),
        });
        yield* Effect.gen(function* () {
          const service = yield* ThreadPullRequestService.make;
          yield* service.start();
          yield* Deferred.succeed(activation, undefined);
          yield* Deferred.await(sweepStarted);
          yield* service.drain;
        }).pipe(Effect.provide(dependencies));

        expect(lookupCwds).toEqual([cwd]);
      }),
  );

  it.effect.each([
    // The repositories are the project's own checkouts, each on whatever branch it is on.
    { name: "in the project folder", checkouts: "/workspace/wrapper", branch: null },
    // The repositories are the thread's worktrees; `web` stands for a checkout off its branch.
    { name: "in a task folder", checkouts: "/worktrees/wrapper/task", branch: "feature/api" },
  ])(
    "links the open pull request of each tracked repository a thread $name changed",
    ({ checkouts, branch }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread: OrchestrationV2ThreadShell = {
            ...threadShell("repositories-thread"),
            branch,
            worktreePath: branch === null ? null : checkouts,
          };
          const project: OrchestrationProjectShell = {
            id: thread.projectId,
            title: "Wrapper",
            workspaceRoot: "/workspace/wrapper",
            trackedFolders: ["api", "web", "docs"].map((name) => ({
              name,
              path: `/workspace/wrapper/${name}`,
            })),
            defaultModelSelection: null,
            scripts: [],
            createdAt: "2026-08-01T00:00:00.000Z",
            updatedAt: "2026-08-01T00:00:00.000Z",
          };
          const activation = yield* Deferred.make<void>();
          const domainEvents = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
          const lookedUp = yield* Queue.unbounded<void>();
          const lookups: Array<{ readonly cwd: string; readonly branch: string }> = [];
          const dispatched: Array<OrchestrationV2ServerCommand> = [];
          // The thread changed api and web, and a folder the project no longer tracks.
          const scopeEvents: ReadonlyArray<OrchestrationV2DomainEvent> = [
            "api",
            "web",
            "removed",
          ].map((name, index) => ({
            id: EventId.make(`seed:scope:${name}`),
            type: "checkpoint-scope.created",
            threadId: thread.id,
            occurredAt: NOW,
            payload: {
              id: CheckpointScopeId.make(`scope-${name}`),
              threadId: thread.id,
              runId: null,
              nodeId: NodeId.make(`node-${name}`),
              parentScopeId: null,
              providerThreadId: ProviderThreadId.make("provider-thread:wrapper"),
              kind: "manual",
              ordinalWithinParent: index,
              advancesAppRunCount: false,
              cwd: `${checkouts}/${name}`,
              repositoryPath: `/workspace/wrapper/${name}`,
              createdAt: NOW,
            },
          }));
          const dependencies = makeDependencies({
            projects: [project],
            threads: [thread],
            extraEvents: scopeEvents,
            streamDomainEvents: Stream.fromQueue(domainEvents),
            dispatched,
            gitManager: {
              localStatus: ({ cwd }) =>
                Effect.succeed({
                  isRepo: true,
                  hasPrimaryRemote: true,
                  refName: cwd.endsWith("/api")
                    ? "feature/api"
                    : branch === null
                      ? "main"
                      : "other",
                  isDefaultRef: !cwd.endsWith("/api") && branch === null,
                  hasWorkingTreeChanges: false,
                  workingTree: { files: [], insertions: 0, deletions: 0 },
                }),
              branchPullRequest: (input) =>
                Queue.offer(lookedUp, undefined).pipe(
                  Effect.map(() => {
                    lookups.push(input);
                    return {
                      number: 7,
                      title: "API change",
                      url: "https://github.com/Acme/API/pull/7",
                      baseRef: "main",
                      headRef: input.branch,
                      state: "open" as const,
                      repositoryKey: "github.com/acme/api",
                      updatedAt: null,
                    };
                  }),
                ),
            },
            backgroundPolicy: {
              shouldRunScopeWork: () => Effect.succeed(false),
              shouldRunOpportunisticWork: Effect.succeed(false),
            },
            activation: Deferred.await(activation),
          });
          yield* Effect.gen(function* () {
            const service = yield* ThreadPullRequestService.make;
            yield* service.start();
            yield* Deferred.succeed(activation, undefined);
            // The startup sweep asks no repository.
            yield* service.drain;
            expect(lookups).toEqual([]);

            const turnEnd = {
              type: "checkpoint.captured",
              threadId: thread.id,
            } as OrchestrationV2DomainEvent;
            yield* Queue.offer(domainEvents, turnEnd);
            yield* Queue.take(lookedUp);
            yield* service.drain;

            // Only the repository on a branch of its own is asked, and nothing touches the
            // thread's own branch.
            expect(lookups).toEqual([{ cwd: `${checkouts}/api`, branch: "feature/api" }]);
            expect(dispatched).toMatchObject([
              {
                type: "thread.pull-request.link",
                threadId: thread.id,
                host: "github.com",
                repository: "acme/api",
                number: 7,
                source: "created",
              },
            ]);

            yield* Queue.offer(domainEvents, turnEnd);
            yield* Queue.take(lookedUp);
            yield* service.drain;
            expect(dispatched).toHaveLength(1);
          }).pipe(Effect.provide(dependencies));
        }),
      ),
  );

  it.effect.each([
    { state: "open", checkedOut: false },
    { state: "merged", checkedOut: false },
    { state: "closed", checkedOut: false },
    { state: "merged", checkedOut: true },
  ] as const)(
    "associates a $state branch PR (checkedOut=$checkedOut) only with threads that predate its completion or saved it",
    ({ state, checkedOut }) =>
      Effect.gen(function* () {
        const reference = {
          projectId: ProjectId.make("project-1"),
          repository: "acme/project",
          number: 42,
          url: "https://github.com/acme/project/pull/42",
        };
        const terminalAt = "2026-09-19T00:00:00.000Z";
        const detected = {
          number: 42,
          url: reference.url,
          title: "Previous staging work",
          baseRef: "main",
          headRef: "staging",
          state,
          updatedAt: terminalAt,
          closedAt: state === "closed" ? terminalAt : null,
          mergedAt: state === "merged" ? terminalAt : null,
          repositoryKey: "github.com/acme/project",
        };
        const threads = [
          { ...threadShell("older"), createdAt: DateTime.makeUnsafe("2026-09-18T00:00:00Z") },
          { ...threadShell("same-time"), createdAt: DateTime.makeUnsafe(terminalAt) },
          threadShell("new"),
          { ...threadShell("saved"), branchPullRequest: reference },
          { ...threadShell("explicit"), linkedPullRequest: reference },
        ].map((thread) => ({ ...thread, branch: "staging" }));
        const project: OrchestrationProjectShell = {
          id: reference.projectId,
          title: "Project",
          workspaceRoot: "/workspace/project",
          defaultModelSelection: null,
          scripts: [],
          createdAt: "2026-08-01T00:00:00.000Z",
          updatedAt: "2026-08-01T00:00:00.000Z",
        };
        const activation = yield* Deferred.make<void>();
        const sweepStarted = yield* Deferred.make<void>();
        const commands: Array<OrchestrationV2ServerCommand> = [];
        const dependencies = makeDependencies({
          projects: [project],
          threads,
          onSnapshotRead: () => Deferred.succeed(sweepStarted, undefined).pipe(Effect.asVoid),
          dispatchMode: "record-only",
          dispatched: commands,
          gitManager: {
            branchPullRequest: () => Effect.succeed(detected),
            checkedOutPullRequest: () => Effect.succeed(checkedOut),
          },
          pullRequestService: {
            summary: () =>
              Effect.succeed({
                ...detected,
                ...reference,
                provider: SourceControlProviderKind.make("github"),
                baseBranch: detected.baseRef,
                headBranch: detected.headRef,
                updatedAt: terminalAt,
              }),
          },
          repositoryIdentity: ACME_IDENTITY,
          activation: Deferred.await(activation),
        });
        yield* Effect.gen(function* () {
          const service = yield* ThreadPullRequestService.make;
          yield* service.start();
          yield* Deferred.succeed(activation, undefined);
          yield* Deferred.await(sweepStarted);
          yield* service.drain;
        }).pipe(Effect.provide(dependencies));

        expect(
          commands
            .map((command) => {
              if (command.type !== "thread.pull-request.sync") throw new Error(command.type);
              expect(command).not.toHaveProperty("linkedPullRequest");
              return [command.threadId, command.branchPullRequest] as const;
            })
            .toSorted(([a], [b]) => a.localeCompare(b)),
        ).toEqual(
          (state === "open" || checkedOut
            ? ["older", "same-time", "new", "explicit"]
            : ["older", "same-time"]
          )
            .toSorted((a, b) => a.localeCompare(b))
            .map((id) => [id, reference]),
        );
      }),
  );

  it.effect.each([
    { state: "merged", sameBranch: false },
    { state: "merged", sameBranch: true },
  ] as const)(
    "restores a $state automatic PR only for its own branch (sameBranch=$sameBranch)",
    ({ state, sameBranch }) =>
      Effect.gen(function* () {
        const savedReference = {
          projectId: ProjectId.make("project-1"),
          repository: "acme/project",
          number: 42,
          url: "https://github.com/acme/project/pull/42",
        };
        const thread = {
          ...threadShell("branch-pr-thread"),
          branch: "main",
          branchPullRequest: savedReference,
          linkedPullRequest: savedReference,
        };
        const project: OrchestrationProjectShell = {
          id: thread.projectId,
          title: "Project",
          workspaceRoot: "/workspace/project",
          defaultModelSelection: null,
          scripts: [],
          createdAt: "2026-08-01T00:00:00.000Z",
          updatedAt: "2026-08-01T00:00:00.000Z",
        };
        const activation = yield* Deferred.make<void>();
        const sweepStarted = yield* Deferred.make<void>();
        const commands: Array<OrchestrationV2ServerCommand> = [];
        let snapshotThread: unknown;
        const dependencies = makeDependencies({
          projects: [project],
          threads: [thread],
          onSeed: (sql) =>
            Effect.gen(function* () {
              yield* sql`INSERT INTO orchestration_events (
                  sequence, event_id, aggregate_kind, stream_id, stream_version, event_type,
                  occurred_at, actor_kind, payload_json, metadata_json, application_event_version
                ) VALUES (7, 'pr-discovery', 'thread', ${thread.id}, 1, 'thread.created',
                  '2026-09-20T00:00:00.000Z', 'system', '{}', '{}', 2)`;
              for (const table of [
                "orchestration_v2_projection_turn_items",
                "orchestration_v2_projection_messages",
                "orchestration_v2_projection_provider_threads",
                "orchestration_v2_projection_runs",
              ]) {
                yield* sql.unsafe(`DROP TABLE ${table}`);
              }
            }).pipe(Effect.orDie),
          onSnapshotRead: (snapshot) => {
            snapshotThread = snapshot.threads[0];
            return Deferred.succeed(sweepStarted, undefined).pipe(Effect.asVoid);
          },
          dispatchMode: "record-only",
          dispatched: commands,
          gitManager: {
            branchPullRequest: () => Effect.succeed(null),
          },
          pullRequestService: {
            summary: () =>
              Effect.succeed({
                ...savedReference,
                provider: SourceControlProviderKind.make("github"),
                title: "Previous branch work",
                state,
                headBranch: sameBranch ? thread.branch : "feature/previous-work",
                baseBranch: "release",
                updatedAt: "2026-09-19T00:00:00.000Z",
              }),
          },
          repositoryIdentity: ACME_IDENTITY,
          activation: Deferred.await(activation),
        });
        yield* Effect.gen(function* () {
          const service = yield* ThreadPullRequestService.make;
          yield* service.start();
          yield* Deferred.succeed(activation, undefined);
          yield* Deferred.await(sweepStarted);
          yield* service.drain;
        }).pipe(Effect.provide(dependencies));

        expect(snapshotThread).toHaveProperty("createdAt", NOW);
        if (sameBranch) {
          expect(commands).toEqual([]);
        } else {
          expect(commands).toHaveLength(1);
          expect(commands[0]).toMatchObject({
            type: "thread.pull-request.sync",
            threadId: thread.id,
            snapshotSequence: 7,
            expected: {
              workspaceRoot: project.workspaceRoot,
              branch: thread.branch,
              worktreePath: thread.worktreePath,
              linkedPullRequest: savedReference,
              branchPullRequest: savedReference,
            },
            branchPullRequest: null,
          });
          expect(commands[0]).not.toHaveProperty("linkedPullRequest");
        }
      }),
  );

  const mergedPullRequest43: GitManager.GitBranchPullRequest = {
    number: 43,
    title: "Replacement work",
    url: "https://github.com/acme/project/pull/43",
    baseRef: "main",
    headRef: "feature/replaced",
    state: "merged",
    repositoryKey: "github.com/acme/project",
    updatedAt: "2026-09-19T00:00:00.000Z",
    closedAt: null,
    mergedAt: "2026-09-19T00:00:00.000Z",
  };

  it.effect.each([
    {
      name: "reopened",
      fresh: { ...mergedPullRequest43, state: "open" as const },
      writes: false,
    },
    { name: "the same merged PR", fresh: mergedPullRequest43, writes: true },
  ])("saves a remembered merged PR only when fresh git state finds $name", ({ fresh, writes }) =>
    Effect.gen(function* () {
      const savedReference = {
        projectId: ProjectId.make("project-1"),
        repository: "acme/project",
        number: 42,
        url: "https://github.com/acme/project/pull/42",
      };
      const thread = {
        ...threadShell("replaced-branch-thread"),
        createdAt: DateTime.makeUnsafe("2026-09-01T00:00:00.000Z"),
        branch: mergedPullRequest43.headRef,
        branchPullRequest: savedReference,
      };
      const project: OrchestrationProjectShell = {
        id: thread.projectId,
        title: "Project",
        workspaceRoot: "/workspace/project",
        defaultModelSelection: null,
        scripts: [],
        createdAt: "2026-08-01T00:00:00.000Z",
        updatedAt: "2026-08-01T00:00:00.000Z",
      };
      const activation = yield* Deferred.make<void>();
      const sweeps = yield* Queue.unbounded<void>();
      const commands: Array<OrchestrationV2ServerCommand> = [];
      const dependencies = makeDependencies({
        projects: [project],
        threads: [thread],
        onSnapshotRead: () => Queue.offer(sweeps, undefined).pipe(Effect.asVoid),
        dispatchMode: "record-only",
        dispatched: commands,
        // Only the fresh read disagrees with the remembered detection.
        gitManager: {
          branchPullRequest: (_input, options) =>
            Effect.succeed(options?.freshGitState === true ? fresh : mergedPullRequest43),
        },
        repositoryIdentity: ACME_IDENTITY,
        backgroundPolicy: {
          shouldRunOpportunisticWork: Effect.succeed(true),
        },
        activation: Deferred.await(activation),
      });
      yield* Effect.gen(function* () {
        const service = yield* ThreadPullRequestService.make;
        yield* service.start();
        yield* Deferred.succeed(activation, undefined);
        yield* Queue.take(sweeps);
        yield* service.drain;
      }).pipe(Effect.provide(dependencies));

      expect(
        commands.map((command) =>
          command.type === "thread.pull-request.sync" ? command.branchPullRequest : command.type,
        ),
      ).toEqual(
        writes
          ? [
              {
                projectId: project.id,
                repository: "acme/project",
                number: 43,
                url: mergedPullRequest43.url,
              },
            ]
          : [],
      );
    }),
  );
});
