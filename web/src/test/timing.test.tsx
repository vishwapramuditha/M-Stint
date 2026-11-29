import { act, fireEvent, render, screen, within } from "@testing-library/react";
import { beforeEach, describe, expect, it } from "vitest";
import LiveTimingPage from "@/app/page";
import { TimingTower } from "@/components/TimingTower";
import { UpcomingCalendar } from "@/components/UpcomingCalendar";
import { applyTimingDelta } from "@/lib/delta";
import { DEMO_SNAPSHOTS } from "@/lib/fixtures";
import {
  formatClockMs,
  formatDurationMs,
  formatGap,
  formatTyreBadge,
  getSegmentColorClass,
} from "@/lib/format";
import { formatLocalSessionTime, formatRelativeSessionWindow } from "@/lib/hub";
import { SyncDelayBuffer } from "@/lib/sync-buffer";
import {
  resolveDefaultSourceMode,
  resolveSameOriginBackend,
  useTimingStore,
} from "@/store/timing-store";

describe("Phase 5 & 6 timing formatters, delta, sync buffer, hub, and memoized UI", () => {
  beforeEach(() => {
    useTimingStore.getState().setSeries("f1");
    useTimingStore.getState().setActiveView("timing");
    useTimingStore.getState().setSearchQuery("");
    useTimingStore.getState().setMobileMenuOpen(false);
    useTimingStore.getState().setSourceMode("demo");
    useTimingStore.getState().setSyncDelaySec(0);
    useTimingStore.getState().setAnimateRows(false);
    useTimingStore.getState().setDemoAutoTick(false);
  });

  it("formats durations, clocks, gaps, MotoGP dual tyres, and sector colors", () => {
    expect(formatDurationMs(null)).toBe("--");
    expect(formatDurationMs(92451)).toBe("1:32.451");
    expect(formatClockMs(45210000)).toBe("12:33:30");

    expect(formatGap({ type: "LEADER", timeMs: null, lapsDown: null })).toBe("LEADER");
    expect(formatGap({ type: "TIME", timeMs: 1482, lapsDown: null })).toBe("+1.482");
    expect(formatGap({ type: "LAPS", timeMs: null, lapsDown: 2 })).toBe("+2 LAPS");

    const motogpTyre = formatTyreBadge({
      compound: "MEDIUM",
      frontCompound: "HARD",
      rearCompound: "MEDIUM",
      ageLaps: 14,
      isNew: true,
    });
    expect(motogpTyre.label).toBe("H/M");
    expect(motogpTyre.ageText).toBe("14L");

    expect(getSegmentColorClass("OVERALL_BEST")).toContain("purple");
    expect(getSegmentColorClass("PERSONAL_BEST")).toContain("emerald");
    expect(getSegmentColorClass("SLOWER")).toContain("amber");
  });

  it("holds frames in SyncDelayBuffer until TV sync delay elapses", () => {
    const buffer = new SyncDelayBuffer<number>(25);
    buffer.enqueue(1, 0);
    buffer.enqueue(2, 5000);

    expect(buffer.drainDue(10000)).toEqual([]);
    expect(buffer.size()).toBe(2);

    expect(buffer.drainDue(25000)).toEqual([1]);
    expect(buffer.size()).toBe(1);

    expect(buffer.drainDue(30000)).toEqual([2]);
    expect(buffer.size()).toBe(0);

    buffer.enqueue(3, 31000);
    buffer.setDelaySec(0);
    expect(buffer.drainDue(31000)).toEqual([3]);
  });

  it("preserves object references for unchanged competitors on delta application", () => {
    const base = DEMO_SNAPSHOTS.f1;
    const next = applyTimingDelta(base, {
      schemaVersion: base.schemaVersion,
      seriesId: "f1",
      sessionId: base.session.sessionId,
      timestampMs: base.timestampMs + 500,
      sequence: base.sequence + 1,
      sessionPatch: {},
      weatherPatch: null,
      competitorOrder: null,
      competitorsUpserted: [
        {
          id: "car-16",
          lastLapMs: 74100,
        },
      ],
      competitorsRemoved: [],
      raceControlAdded: [],
      feedHealthPatch: {},
    });

    expect(next.competitors[0].lastLapMs).toBe(74100);
    // Untouched rows retain exact object identity.
    expect(next.competitors[1]).toBe(base.competitors[1]);
    expect(next.competitors[2]).toBe(base.competitors[2]);
    expect(next.competitors[3]).toBe(base.competitors[3]);
  });

  it("does not re-render unaffected TimingRow components when only P1 updates", () => {
    const renderCounts: Record<string, number> = {};
    render(
      <TimingTower
        onRowRender={(id) => {
          renderCounts[id] = (renderCounts[id] ?? 0) + 1;
        }}
      />,
    );

    expect(renderCounts["car-16"]).toBe(1);
    expect(renderCounts["car-81"]).toBe(1);
    expect(renderCounts["car-4"]).toBe(1);

    act(() => {
      const base = DEMO_SNAPSHOTS.f1;
      useTimingStore.getState().applyDelta({
        schemaVersion: base.schemaVersion,
        seriesId: "f1",
        sessionId: base.session.sessionId,
        timestampMs: base.timestampMs + 400,
        sequence: base.sequence + 1,
        sessionPatch: {},
        weatherPatch: null,
        competitorOrder: null,
        competitorsUpserted: [
          {
            id: "car-16",
            sectors: [
              {
                index: 1,
                label: "S1",
                timeMs: 18999,
                isCumulative: false,
                status: "OVERALL_BEST",
              },
              ...base.competitors[0].sectors.slice(1),
            ],
          },
        ],
        competitorsRemoved: [],
        raceControlAdded: [],
        feedHealthPatch: {},
      });
    });

    expect(renderCounts["car-16"]).toBe(2);
    expect(renderCounts["car-81"]).toBe(1);
    expect(renderCounts["car-4"]).toBe(1);
    expect(renderCounts["car-23"]).toBe(1);
  });

  it("renders multi-series switcher, class filtering, and TV sync delay slider", () => {
    render(<LiveTimingPage />);

    expect(screen.getByText("Charles Leclerc")).toBeInTheDocument();

    // Switch to WEC and filter by LMGT3.
    fireEvent.click(screen.getByRole("button", { name: "WEC" }));
    expect(screen.getByText("Alessandro Pier Guidi")).toBeInTheDocument();
    expect(screen.getByText("Richard Lietz")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /^LMGT3 \(/ }));
    expect(screen.queryByText("Alessandro Pier Guidi")).not.toBeInTheDocument();
    expect(screen.getByText("Richard Lietz")).toBeInTheDocument();

    // Switch to WRC and confirm rally driver + stage metadata render.
    fireEvent.click(screen.getByRole("button", { name: "WRC" }));
    expect(screen.getByText("Kalle Rovanpera")).toBeInTheDocument();

    // Adjust spoiler-free TV sync delay slider.
    const slider = screen.getByLabelText("TV Sync Delay");
    fireEvent.change(slider, { target: { value: "35" } });
    expect(useTimingStore.getState().syncDelaySec).toBe(35);
    expect(screen.getByText("35s")).toBeInTheDocument();

    // Open Weekend Hub and verify global Live Now banner + local-timezone calendar.
    expect(screen.getByLabelText("Live Now across global motorsport")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: /Weekend Hub/i }));
    const calendarSection = screen.getByLabelText("Upcoming This Weekend");
    expect(within(calendarSection).getByText("Upcoming This Weekend")).toBeInTheDocument();
    const daytonaCard = within(calendarSection).getByRole("button", { name: /Daytona 500/i });
    expect(daytonaCard).toBeInTheDocument();

    // Clicking a session card jumps back into its live Timing Tower.
    fireEvent.click(daytonaCard);
    expect(screen.getByText("William Byron")).toBeInTheDocument();
  });

  it("formats UpcomingCalendar timestamps in the requested local timezone", () => {
    const formattedIst = formatLocalSessionTime(
      "2026-07-05T14:00:00Z",
      "Asia/Colombo",
    );
    expect(formattedIst).toContain("19:30");

    render(
      <UpcomingCalendar
        timeZone="Asia/Colombo"
        sessions={[
          {
            sessionId: "test-tz-1",
            seriesId: "f1",
            eventId: "f1-gb",
            eventName: "British Grand Prix",
            sessionName: "Race",
            sessionType: "RACE",
            startsAt: "2026-07-05T14:00:00Z",
            endsAt: "2026-07-05T16:00:00Z",
            preWindowMinutes: 15,
            postWindowMinutes: 30,
            enabled: true,
            isActiveWindow: false,
          },
        ]}
      />,
    );
    expect(screen.getByText("Asia/Colombo")).toBeInTheDocument();
    expect(screen.getByText(/British Grand Prix/)).toBeInTheDocument();
    expect(
      formatRelativeSessionWindow(
        "2026-12-06T13:00:00Z",
        "2026-12-06T15:00:00Z",
        Date.parse("2026-11-29T13:00:00Z"),
      ),
    ).toBe("Starts in 7d");
  });

  it("auto-selects Live WS when NEXT_PUBLIC_API_URL is configured or hosted same-origin", () => {
    expect(resolveDefaultSourceMode(undefined, undefined)).toBe("demo");
    expect(resolveDefaultSourceMode("https://mstint-api.herokuapp.com", undefined)).toBe("ws");
    expect(resolveDefaultSourceMode("https://mstint-api.herokuapp.com", "demo")).toBe("demo");

    expect(
      resolveSameOriginBackend(
        { protocol: "https:", origin: "https://mstint.herokuapp.com", port: "" },
        undefined,
        undefined,
      ),
    ).toEqual({
      backendUrl: "https://mstint.herokuapp.com",
      sourceMode: "ws",
    });
    expect(
      resolveSameOriginBackend(
        { protocol: "http:", origin: "http://localhost:3000", port: "3000" },
        undefined,
        undefined,
      ),
    ).toBeNull();
  });

  it("clears demo rows when switching to Live WS and toggles API URL config cleanly", () => {
    render(<LiveTimingPage />);
    expect(screen.getByText("Charles Leclerc")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: /Live WS/i }));
    expect(screen.queryByText("Charles Leclerc")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Preview Demo Simulation/i })).toBeInTheDocument();

    // Custom backend URL input stays tucked away behind the API button until toggled.
    expect(screen.queryByLabelText("Backend API URL")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Toggle custom backend URL" }));
    expect(screen.getByLabelText("Backend API URL")).toBeInTheDocument();
  });

  it("renders Vercel-style overview grid and filters drivers via search toolbar", () => {
    render(<LiveTimingPage />);

    // Filter Timing Tower live via search input.
    const searchInput = screen.getByLabelText("Search drivers, teams, or series");
    fireEvent.change(searchInput, { target: { value: "Piastri" } });
    expect(screen.getByText("Oscar Piastri")).toBeInTheDocument();
    expect(screen.queryByText("Charles Leclerc")).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Clear search" }));
    expect(screen.getByText("Charles Leclerc")).toBeInTheDocument();

    // Switch to Vercel-style Overview card grid and jump into WEC.
    fireEvent.click(screen.getByRole("button", { name: "Overview grid view" }));
    expect(screen.getByLabelText("Championships overview grid")).toBeInTheDocument();
    expect(screen.getByText("Championships (7)")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Inspect FIA WEC dashboard card" }));
    expect(screen.getByText("Alessandro Pier Guidi")).toBeInTheDocument();
  });
});
