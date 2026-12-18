import { describe, expect, test } from "vitest";
import { stageElapsedMs } from "./debug";

describe("stageElapsedMs", () => {
  const started_at = "2026-12-17T15:15:12Z";
  const runEnd = "2026-12-17T15:15:35Z";
  const now = new Date("2026-12-18T10:00:00Z").getTime();

  test("a closed stage of a finished run is measured to its own end", () => {
    expect(stageElapsedMs({ started_at, finished_at: "2026-12-17T15:15:22Z" }, runEnd, now)).toEqual({ ms: 10_000, lateMs: 0 });
  });
  test("an open stage of a finished run ends when the run did, not now", () => {
    expect(stageElapsedMs({ started_at, finished_at: null }, runEnd, now)).toEqual({ ms: 23_000, lateMs: 0 });
  });
  test("a stage closed hours after its run ended is measured to the run's end, and the late close is reported", () => {
    // The shape seen on staging: run failed at 15:15:35, stage closed at 17:18:13.
    expect(stageElapsedMs({ started_at, finished_at: "2026-12-17T17:18:13Z" }, runEnd, now)).toEqual({ ms: 23_000, lateMs: 7_358_000 });
  });
  test("a stage of a live run is measured to its end, or to now while open", () => {
    expect(stageElapsedMs({ started_at, finished_at: "2026-12-17T15:15:22Z" }, null, now)).toEqual({ ms: 10_000, lateMs: 0 });
    expect(stageElapsedMs({ started_at, finished_at: null }, null, now).ms).toBe(now - new Date(started_at).getTime());
  });
  test("never negative", () => {
    expect(stageElapsedMs({ started_at, finished_at: "2026-12-17T15:00:00Z" }, null, now).ms).toBe(0);
  });
});

describe("a stage that began after its run ended", () => {
  test("is measured on its own, not clamped to 0", () => {
    const runEnd = "2026-12-17T15:15:35Z";
    expect(stageElapsedMs({ started_at: "2026-12-17T15:15:40Z", finished_at: "2026-12-17T15:15:52Z" }, runEnd)).toEqual({ ms: 12_000, lateMs: 0 });
    expect(stageElapsedMs({ started_at: "2026-12-17T15:15:40Z", finished_at: null }, runEnd).ms).toBe(0);
  });
});
