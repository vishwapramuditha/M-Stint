import type { SeriesId, SessionType, TimingFormat, TrackStatus } from "@mstint/types";

export interface HubLiveSession {
  seriesId: SeriesId;
  eventId: string;
  eventName: string;
  sessionId: string;
  sessionName: string;
  status: TrackStatus;
  timingFormat: TimingFormat;
  currentLap: number | null;
  totalLaps: number | null;
  timeRemainingMs: number | null;
  leaderName: string | null;
  leaderTeamColor: string | null;
  competitorCount: number;
  timestampMs: number;
}

export interface HubScheduledSession {
  sessionId: string;
  seriesId: SeriesId;
  eventId: string;
  eventName: string;
  sessionName: string;
  sessionType: SessionType;
  startsAt: string;
  endsAt: string;
  preWindowMinutes: number;
  postWindowMinutes: number;
  enabled: boolean;
  isActiveWindow: boolean;
}

export interface HubResponse {
  generatedAt: string;
  liveNow: HubLiveSession[];
  upcomingWeekend: HubScheduledSession[];
  supportedSeries: {
    seriesId: SeriesId;
    displayName: string;
    shortName: string;
    classes: string[];
    adapterAvailable: boolean;
  }[];
}

export function getBrowserTimezone(): string {
  try {
    return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
  } catch {
    return "UTC";
  }
}

export function formatLocalSessionTime(
  isoString: string,
  timeZone?: string,
): string {
  const date = new Date(isoString);
  if (Number.isNaN(date.getTime())) {
    return isoString;
  }
  return new Intl.DateTimeFormat(undefined, {
    weekday: "short",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    timeZoneName: "short",
    ...(timeZone ? { timeZone } : {}),
  }).format(date);
}

export function formatRelativeSessionWindow(
  startsAtIso: string,
  endsAtIso: string,
  nowMs: number = Date.now(),
): string {
  const startMs = new Date(startsAtIso).getTime();
  const endMs = new Date(endsAtIso).getTime();
  if (nowMs >= startMs && nowMs <= endMs) {
    return "LIVE NOW";
  }
  if (nowMs > endMs) {
    return "FINISHED";
  }
  const diffMin = Math.max(1, Math.round((startMs - nowMs) / 60000));
  if (diffMin < 60) {
    return `Starts in ${diffMin}m`;
  }
  const totalHours = Math.floor(diffMin / 60);
  if (totalHours >= 24) {
    const days = Math.floor(totalHours / 24);
    const remHours = totalHours % 24;
    return remHours === 0 ? `Starts in ${days}d` : `Starts in ${days}d ${remHours}h`;
  }
  const mins = diffMin % 60;
  return mins === 0 ? `Starts in ${totalHours}h` : `Starts in ${totalHours}h ${mins}m`;
}

export function buildDemoWeekendSchedule(nowMs: number = Date.now()): HubScheduledSession[] {
  const iso = (offsetMin: number) => new Date(nowMs + offsetMin * 60_000).toISOString();
  return [
    {
      sessionId: "demo-f1-race",
      seriesId: "f1",
      eventId: "2026-f1-monaco",
      eventName: "Monaco Grand Prix",
      sessionName: "Grand Prix Race",
      sessionType: "RACE",
      startsAt: iso(-30),
      endsAt: iso(90),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: true,
    },
    {
      sessionId: "demo-wec-lemans",
      seriesId: "wec",
      eventId: "2026-wec-le-mans",
      eventName: "24 Hours of Le Mans",
      sessionName: "24H Endurance Race",
      sessionType: "RACE",
      startsAt: iso(-180),
      endsAt: iso(1260),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: true,
    },
    {
      sessionId: "demo-f2-feature",
      seriesId: "f2",
      eventId: "2026-f2-silverstone",
      eventName: "Silverstone F2 Round",
      sessionName: "Feature Race",
      sessionType: "RACE",
      startsAt: iso(95),
      endsAt: iso(165),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: false,
    },
    {
      sessionId: "demo-motogp-mugello",
      seriesId: "motogp",
      eventId: "2026-motogp-mugello",
      eventName: "Italian MotoGP",
      sessionName: "Grand Prix Race",
      sessionType: "RACE",
      startsAt: iso(190),
      endsAt: iso(250),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: false,
    },
    {
      sessionId: "demo-wrc-ss4",
      seriesId: "wrc",
      eventId: "2026-wrc-finland",
      eventName: "Secto Rally Finland",
      sessionName: "SS4 Ouninpohja 1",
      sessionType: "STAGE",
      startsAt: iso(310),
      endsAt: iso(370),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: false,
    },
    {
      sessionId: "demo-nascar-daytona",
      seriesId: "nascar",
      eventId: "2026-nascar-daytona-500",
      eventName: "Daytona 500",
      sessionName: "Cup Series Race",
      sessionType: "RACE",
      startsAt: iso(480),
      endsAt: iso(690),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: false,
    },
    {
      sessionId: "demo-f3-sprint",
      seriesId: "f3",
      eventId: "2026-f3-spa",
      eventName: "Spa-Francorchamps F3",
      sessionName: "Sprint Race",
      sessionType: "SPRINT",
      startsAt: iso(60),
      endsAt: iso(110),
      preWindowMinutes: 15,
      postWindowMinutes: 30,
      enabled: true,
      isActiveWindow: false,
    },
  ].sort((a, b) => a.startsAt.localeCompare(b.startsAt)) as HubScheduledSession[];
}
