import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { CommandId, ProjectId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as VcsStatusBroadcaster from "../vcs/VcsStatusBroadcaster.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as WorktreeBranchSync from "./WorktreeBranchSync.ts";

const projectId = ProjectId.make("project:branch-sync");
const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };

it.effect(
  "reconciles shared worktree branches across symlinks and archives without changing root or other checkouts",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-worktree-branch-sync-" });
        const worktreeDir = path.join(root, "worktree");
        const linkDir = path.join(root, "link-worktree");
        const otherDir = path.join(root, "other");
        yield* fs.makeDirectory(worktreeDir, { recursive: true });
        yield* fs.makeDirectory(otherDir, { recursive: true });
        yield* fs.symlink(worktreeDir, linkDir);
        const realWorktreeDir = yield* fs.realPath(worktreeDir);

        const driver = yield* GitVcsDriver.GitVcsDriver;
        for (const args of [
          ["init", "-b", "union"],
          ["-c", "user.email=t@t", "-c", "user.name=t", "commit", "--allow-empty", "-m", "init"],
        ]) {
          yield* driver.execute({ operation: "test.initRepo", cwd: realWorktreeDir, args });
        }

        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const createThread = (id: string, branch: string, worktreePath: string | null) =>
          orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create:${id}`),
            threadId: ThreadId.make(id),
            projectId,
            title: id,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch,
            worktreePath,
            createdBy: "user",
            creationSource: "web",
          });

        yield* createThread("generated", "t3/unify-converter-branches", realWorktreeDir);
        yield* createThread("shared", "t3/bfc349ae", linkDir);
        yield* createThread("current", "union", realWorktreeDir);
        yield* createThread("root", "main", null);
        yield* createThread("other", "feature", otherDir);
        yield* createThread("archived", "t3/bfc349ae", realWorktreeDir);
        yield* orchestrator.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("archive:archived"),
          threadId: ThreadId.make("archived"),
        });

        const updatesDone = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter((event) => event.type === "thread.metadata-updated"),
          Stream.take(3),
          Stream.runCollect,
          Effect.forkScoped,
        );
        const reconciled = yield* Deferred.make<void>();
        yield* Layer.build(
          WorktreeBranchSync.layer.pipe(
            Layer.provide(
              VcsStatusBroadcaster.layerTestWith({
                streamBranchChanges: Stream.fromIterable([null, "t3/bfc349ae", "union"]).pipe(
                  Stream.map((refName) => ({ cwd: realWorktreeDir, refName })),
                  Stream.ensuring(Deferred.succeed(reconciled, undefined)),
                ),
              }),
            ),
          ),
        );
        yield* Deferred.await(reconciled);
        yield* Fiber.join(updatesDone);

        const branchOf = (id: string) =>
          projections.getThreadShell(ThreadId.make(id)).pipe(Effect.map((shell) => shell?.branch));

        assert.deepEqual(
          {
            generated: yield* branchOf("generated"),
            shared: yield* branchOf("shared"),
            current: yield* branchOf("current"),
            root: yield* branchOf("root"),
            other: yield* branchOf("other"),
            archived: yield* branchOf("archived"),
          },
          {
            generated: "union",
            shared: "union",
            current: "union",
            root: "main",
            other: "feature",
            archived: "union",
          },
        );
      }),
    ).pipe(
      Effect.provide(
        (() => {
          const layerPlatform = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
          const layerReplay = ProviderReplayHarness.layerWithRegistry(
            { name: "worktree-branch-sync" },
            ProviderAdapterRegistry.layerFromAdapters([]),
            { runEffectWorker: false },
          );
          const layerVcsServerConfig = ServerConfig.layerTest(process.cwd(), {
            prefix: "t3-branch-sync-vcs-",
          }).pipe(Layer.provide(layerPlatform));
          const layerVcsProcess = VcsProcess.layer.pipe(
            Layer.provide(layerVcsServerConfig),
            Layer.provide(layerPlatform),
          );
          const layerGitDriver = GitVcsDriver.layer.pipe(
            Layer.provide(layerVcsProcess),
            Layer.provide(layerVcsServerConfig),
            Layer.provide(layerPlatform),
          );
          const layerVcsRegistry = VcsDriverRegistry.layer.pipe(
            Layer.provide(layerVcsProcess),
            Layer.provide(layerVcsServerConfig),
            Layer.provide(layerPlatform),
          );
          const layerGitWorkflow = GitWorkflowService.layerGitOnly.pipe(
            Layer.provide(layerGitDriver),
            Layer.provide(layerVcsRegistry),
            Layer.provide(layerPlatform),
          );
          return Layer.mergeAll(layerReplay, layerGitDriver, layerGitWorkflow, layerPlatform);
        })(),
      ),
    ),
);
