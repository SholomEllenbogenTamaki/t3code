import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { CodexProviderCapabilitiesV2 } from "./Adapters/CodexAdapterV2.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "./testkit/ProviderReplayHarness.ts";
import * as ThreadImportService from "./ThreadImportService.ts";

// A thread handed off from another environment arrives with its conversation as run-less
// imported history, which the orchestrator hands to the first run here. The run itself is
// the orchestrator's; this covers what the import writes and that a retry writes nothing.

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const codexDriver = ProviderDriverKind.make("codex");
const stubCodexAdapter: ProviderAdapter.ProviderAdapterV2["Service"] = {
  instanceId: modelSelection.instanceId,
  driver: codexDriver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("ThreadImportService test does not execute provider turns"),
};
const source = {
  environmentId: EnvironmentId.make("environment:laptop"),
  threadId: ThreadId.make("thread:on-the-laptop"),
  handoffId: "handoff-1",
};
const history = [
  {
    role: "user" as const,
    text: "Find why the login test flakes.",
    createdAt: "2026-10-06T10:00:00.000Z",
  },
  {
    role: "assistant" as const,
    text: "The session cookie races the redirect.",
    createdAt: "2026-10-06T10:01:00.000Z",
  },
];
const request = {
  source,
  projectId: ProjectId.make("project:box"),
  title: "Flaky login test",
  modelSelection,
  runtimeMode: "full-access" as const,
  interactionMode: "default" as const,
  linkOrigin: { sessionId: "session-laptop", label: "T3 Code · Laptop" },
  messages: history,
  continuationPrompt: "Carry on from where you stopped on the laptop.",
};

const layerFor = (rejectContinuation = false) =>
  ThreadImportService.layer.pipe(
    Layer.provideMerge(
      ProviderReplayHarness.layerWithRegistry(
        { name: rejectContinuation ? "thread-import-reject" : "thread-import" },
        ProviderAdapterRegistry.layerFromAdapters([stubCodexAdapter]),
        {
          runEffectWorker: false,
          ...(rejectContinuation
            ? {
                settings: {
                  providerInstances: {
                    [modelSelection.instanceId]: {
                      driver: ProviderDriverKind.make("codex"),
                      enabled: false,
                    },
                  },
                },
              }
            : {}),
        },
      ),
    ),
    Layer.provide(NodeCrypto.layer),
  );

it.effect("an import writes the conversation as imported history, once", () =>
  Effect.gen(function* () {
    const imports = yield* ThreadImportService.ThreadImportService;
    const projections = yield* ProjectionStore.ProjectionStoreV2;

    const first = yield* imports.importThread(request);
    assert.isTrue(first.created);
    assert.isNotNull(first.runId);
    const projection = yield* projections.getThreadProjection(first.threadId);
    assert.equal(projection.thread.historyOrigin, "v1_import");
    assert.deepEqual(projection.thread.linkOrigin, request.linkOrigin);
    assert.deepEqual(
      projection.messages
        .filter((message) => message.runId === null)
        .map((message) => [message.role, message.text, message.runId]),
      history.map((message) => [message.role, message.text, null]),
    );
    assert.equal(projection.runs.length, 1);
    assert.equal(projection.runs[0]?.id, first.runId);

    // A retry returns the same thread, writes nothing, and replays the same command.
    const retried = yield* imports.importThread(request);
    assert.deepEqual(retried, { ...first, created: false });
    const after = yield* projections.getThreadProjection(first.threadId);
    assert.equal(after.messages.length, projection.messages.length);
    assert.equal(after.runs.length, 1);

    // Landing in another project is refused, not silently moved.
    const moved = yield* imports
      .importThread({ ...request, projectId: ProjectId.make("project:other") })
      .pipe(Effect.flip);
    assert.equal(moved._tag, "ThreadImportProjectMismatchError");

    // Another link cannot continue a thread it did not move here.
    const foreign = yield* imports
      .importThread({
        ...request,
        linkOrigin: { sessionId: "session-other", label: "T3 Code · Other" },
      })
      .pipe(Effect.flip);
    assert.equal(foreign._tag, "ThreadImportOtherLinkError");

    // Another handoff of the same source thread is a new thread; without a prompt, no run.
    const again = yield* imports.importThread({
      ...request,
      source: { ...source, handoffId: "handoff-2" },
      continuationPrompt: undefined,
    });
    assert.notEqual(again.threadId, first.threadId);
    assert.isNull(again.runId);
    const againProjection = yield* projections.getThreadProjection(again.threadId);
    assert.equal(againProjection.runs.length, 0);
  }).pipe(Effect.provide(layerFor())),
);

it.effect("a continuation failure still confirms the imported thread", () =>
  Effect.gen(function* () {
    const imports = yield* ThreadImportService.ThreadImportService;
    const first = yield* imports.importThread(request);
    assert.isTrue(first.created);
    assert.isNull(first.runId);
    const retried = yield* imports.importThread(request);
    assert.deepEqual(retried, { ...first, created: false });
  }).pipe(Effect.provide(layerFor(true))),
);
