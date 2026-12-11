import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as KeepAwake from "./KeepAwake.ts";

describe("KeepAwake.holdWhileWanted", () => {
  it.effect("keeps one hold across a gap shorter than the grace and releases after it", () =>
    Effect.gen(function* () {
      const wanted = yield* Queue.unbounded<boolean>();
      const transitions = yield* Queue.unbounded<"held" | "released">();
      const hold = Effect.acquireRelease(Queue.offer(transitions, "held"), () =>
        Queue.offer(transitions, "released"),
      ).pipe(Effect.andThen(Effect.never), Effect.scoped);
      yield* KeepAwake.holdWhileWanted(Stream.fromQueue(wanted), hold, "60 seconds").pipe(
        Effect.forkScoped,
      );

      yield* Queue.offer(wanted, true);
      expect(yield* Queue.take(transitions)).toBe("held");

      yield* Queue.offer(wanted, false);
      yield* TestClock.adjust("30 seconds");
      yield* Queue.offer(wanted, true);
      yield* TestClock.adjust("120 seconds");
      expect(yield* Queue.size(transitions)).toBe(0);

      yield* Queue.offer(wanted, false);
      yield* TestClock.adjust("120 seconds");
      expect(yield* Queue.take(transitions)).toBe("released");
      expect(yield* Queue.size(transitions)).toBe(0);
    }),
  );
});

describe("KeepAwake.followActiveRuns", () => {
  it.effect("follows active runs and asks the database only when the last one ends", () =>
    Effect.gen(function* () {
      const database = new Set(["run-a"]);
      let reads = 0;
      const readActiveRunIds = Effect.sync(() => {
        reads++;
        return new Set(database);
      });
      const changes = yield* Queue.unbounded<{ readonly id: string; readonly status: string }>();
      const wanted = yield* Queue.unbounded<boolean>();
      yield* KeepAwake.followActiveRuns(readActiveRunIds, Stream.fromQueue(changes)).pipe(
        Stream.runForEach((value) => Queue.offer(wanted, value)),
        Effect.forkScoped,
      );
      const change = (id: string, status: string) =>
        Effect.gen(function* () {
          if (["preparing", "starting", "running"].includes(status)) database.add(id);
          else database.delete(id);
          yield* Queue.offer(changes, { id, status });
          return yield* Queue.take(wanted);
        });

      expect(yield* Queue.take(wanted)).toBe(true);
      expect(yield* change("run-b", "preparing")).toBe(true);
      expect(yield* change("run-b", "running")).toBe(true);
      expect(yield* change("run-a", "completed")).toBe(true);
      expect(yield* change("run-c", "queued")).toBe(true);
      expect(reads).toBe(1);
      expect(yield* change("run-b", "cancelled")).toBe(false);
      expect(reads).toBe(2);

      // A run the stream never reported active is still found when the set empties.
      database.add("run-hidden");
      expect(yield* change("run-d", "starting")).toBe(true);
      expect(yield* change("run-d", "failed")).toBe(true);
      expect(yield* change("run-hidden", "completed")).toBe(false);
    }),
  );
});
