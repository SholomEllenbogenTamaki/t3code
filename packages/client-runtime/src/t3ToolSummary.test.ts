import { describe, expect, it } from "vite-plus/test";

import { summarizeT3ToolCalls, type T3ToolSummaryCall } from "./t3ToolSummary.ts";

function completed(input: unknown, output?: unknown): T3ToolSummaryCall {
  return { input, output, outcome: "completed" };
}

describe("summarizeT3ToolCalls", () => {
  it("excludes failed and unfinished sends even if the provider reports completed", () => {
    const calls: T3ToolSummaryCall[] = [
      completed({ threadId: "success" }, { messageId: "ok", threadId: "success" }),
      completed(
        { threadId: "failed" },
        { isError: true, structuredContent: { threadId: "failed" } },
      ),
      completed({ threadId: "failed" }, [
        { type: "text", text: JSON.stringify({ _tag: "OrchestratorMcpFailure" }) },
      ]),
      { input: { threadId: "cancelled" }, output: undefined, outcome: "unfinished" },
    ];
    expect(summarizeT3ToolCalls("thread-send", calls)).toEqual({
      label: "Sent 1 message to 1 thread",
      failedCount: 2,
    });
    expect(summarizeT3ToolCalls("thread-send", [calls[1]!])).toEqual({
      label: "Tried to send 1 message to 1 thread",
      failedCount: 1,
    });
  });

  it("does not confuse a child's failure or wait timeout with failure of the orchestration call", () => {
    const failedChild = { taskId: "task-1", status: "failed", summary: "command not found" };
    expect(
      summarizeT3ToolCalls("delegate", [completed({}, failedChild), completed({}, failedChild)]),
    ).toEqual({
      label: "Delegated 1 task",
      failedCount: 0,
    });
    expect(
      summarizeT3ToolCalls(
        "task-status",
        Array.from({ length: 4 }, () => completed({ taskId: "task-1" }, failedChild)),
      ).label,
    ).toBe("Checked task status 4 times");
    expect(
      summarizeT3ToolCalls("thread-wait", [
        completed({ threadId: "thread-1" }, { threadId: "thread-1", timedOut: true }),
      ]),
    ).toEqual({
      label: "Waited on 1 thread",
      failedCount: 0,
    });
  });

  it("counts each task a batch delegation or bulk stop names", () => {
    expect(
      summarizeT3ToolCalls("delegate", [
        completed(
          { tasks: [{ task: "a" }, { task: "b" }, { task: "c" }] },
          {
            tasks: [
              { index: 0, taskId: "task-a", status: "running" },
              { index: 2, taskId: "task-c", status: "running" },
            ],
            failed: [{ index: 1, code: "provider_unavailable", message: "No provider." }],
          },
        ),
        completed({ task: "d" }, { taskId: "task-d", status: "running" }),
      ]).label,
    ).toBe("Delegated 3 tasks");
    expect(
      summarizeT3ToolCalls("task-cancel", [
        completed({ taskIds: ["task-a", "task-c"] }, { matched: 2, failed: [] }),
        completed({ all: true }, { matched: 5, failed: [] }),
      ]).label,
    ).toBe("Requested cancellation of 7 tasks");
  });
});
