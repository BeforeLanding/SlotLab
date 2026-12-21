import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';
import {
  buildSummaryOutput,
  deterministicInt,
  formatSlotStartIso,
  parseAppUrls,
  resolveBenchDay,
} from './lib/common.js';

const APP_URLS = parseAppUrls();
const BENCH_DAY_0 = resolveBenchDay();
const BENCH_DAY_1 = (__ENV.BENCH_DAY_1 || '').trim() || addDaysIso(BENCH_DAY_0, 1);
const BENCH_DAY_2 = (__ENV.BENCH_DAY_2 || '').trim() || addDaysIso(BENCH_DAY_0, 2);
const DAYS = [BENCH_DAY_0, BENCH_DAY_1, BENCH_DAY_2];

const READ_RATE = parseInt(__ENV.READ_RATE || '120', 10);
const WRITE_RATE = parseInt(__ENV.WRITE_RATE || '6', 10);
const DURATION = __ENV.DURATION || '60s';
const SEED = parseInt(__ENV.SEED || '20260401', 10);
const RUN_TAG = __ENV.RUN_TAG || 'cal-default';
const READ_TIMEOUT = __ENV.READ_TIMEOUT || '5s';
const WRITE_TIMEOUT = __ENV.WRITE_TIMEOUT || '10s';

// Separate read metrics by HTTP outcome
const calRead200Duration = new Trend('cal_read_200_duration', true);
const calRead503Duration = new Trend('cal_read_503_duration', true);
const calReadStatus200 = new Counter('cal_read_status_200');
const calReadStatus503 = new Counter('cal_read_status_503');
const calReadStatusOther = new Counter('cal_read_status_other');
const calReadTimeout = new Counter('cal_read_timeout');

// Separate accompanying write metrics (hold + cancel)
const writeHold201Duration = new Trend('write_hold_201_duration', true);
const writeHoldStatus201 = new Counter('write_hold_status_201');
const writeHoldStatus409 = new Counter('write_hold_status_409');
const writeHoldStatus503 = new Counter('write_hold_status_503');
const writeHoldStatusOther = new Counter('write_hold_status_other');
const writeHoldTimeout = new Counter('write_hold_timeout');

const writeCancel200Duration = new Trend('write_cancel_200_duration', true);
const writeCancelStatus200 = new Counter('write_cancel_status_200');
const writeCancelStatusOther = new Counter('write_cancel_status_other');
const writeCancelTimeout = new Counter('write_cancel_timeout');

// 9 hot keys: weighted so Pool 2 Day 0 gets 60%, Pool 2 Day 1 gets 20%, remaining 7 keys share 20%
const HOT_KEYS = [
  { poolId: 2, dayIdx: 0 },
  { poolId: 2, dayIdx: 1 },
  { poolId: 2, dayIdx: 2 },
  { poolId: 1, dayIdx: 0 },
  { poolId: 1, dayIdx: 1 },
  { poolId: 1, dayIdx: 2 },
  { poolId: 3, dayIdx: 0 },
  { poolId: 3, dayIdx: 1 },
  { poolId: 3, dayIdx: 2 },
];

const scenarios = {
  calendar_read: {
    executor: 'constant-arrival-rate',
    exec: 'runCalendarRead',
    rate: READ_RATE,
    timeUnit: '1s',
    duration: DURATION,
    preAllocatedVUs: Math.max(40, Math.min(180, READ_RATE)),
    maxVUs: Math.max(120, Math.min(300, READ_RATE * 2)),
    gracefulStop: '10s',
  },
};

if (WRITE_RATE > 0) {
  scenarios.accompanying_write = {
    executor: 'constant-arrival-rate',
    exec: 'runAccompanyingWrite',
    rate: WRITE_RATE,
    timeUnit: '1s',
    duration: DURATION,
    preAllocatedVUs: Math.max(8, WRITE_RATE * 2),
    maxVUs: Math.max(24, WRITE_RATE * 6),
    gracefulStop: '10s',
  };
}

export const options = {
  scenarios,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
  noConnectionReuse: false,
  discardResponseBodies: false,
};

function addDaysIso(isoDate, deltaDays) {
  const parts = isoDate.split('-').map((n) => parseInt(n, 10));
  const dt = new Date(Date.UTC(parts[0], parts[1] - 1, parts[2] + deltaDays));
  const y = dt.getUTCFullYear();
  const m = String(dt.getUTCMonth() + 1).padStart(2, '0');
  const d = String(dt.getUTCDate()).padStart(2, '0');
  return `${y}-${m}-${d}`;
}

function selectReadKey(iter) {
  const bucket = deterministicInt(SEED + 101, iter, 100);
  if (bucket < 60) {
    return HOT_KEYS[0]; // Pool 2 Day 0 (60%)
  }
  if (bucket < 80) {
    return HOT_KEYS[1]; // Pool 2 Day 1 (20%)
  }
  return HOT_KEYS[2 + deterministicInt(SEED + 202, iter, 7)]; // remaining 7 keys (20%)
}

export function runCalendarRead() {
  const iter = exec.scenario.iterationInTest;
  const key = selectReadKey(iter);
  const day = DAYS[key.dayIdx];
  const memberId = 1001 + deterministicInt(SEED + 303, iter, 400);
  const baseUrl = APP_URLS[iter % APP_URLS.length];

  const res = http.get(`${baseUrl}/v1/pools/${key.poolId}/calendar?day=${day}`, {
    headers: {
      Authorization: `Bearer member-${memberId}`,
    },
    timeout: READ_TIMEOUT,
    tags: { endpoint: 'calendar_read' },
  });

  if (res.status === 0) {
    calReadTimeout.add(1);
    return;
  }
  if (res.status === 200) {
    calReadStatus200.add(1);
    calRead200Duration.add(res.timings.duration);
    return;
  }
  if (res.status === 503) {
    calReadStatus503.add(1);
    calRead503Duration.add(res.timings.duration);
    return;
  }
  calReadStatusOther.add(1);
}

export function runAccompanyingWrite() {
  const iter = exec.scenario.iterationInTest;
  // Write mostly to the hottest read keys (Pool 2 Day 0 / Day 1) so post-commit DEL exercises real invalidation
  const key = iter % 3 === 0 ? HOT_KEYS[1] : HOT_KEYS[0];
  const day = DAYS[key.dayIdx];
  // Rotate across 400 members (1001..1400) and slots 4..20 (2 slots = 60 min) to avoid artificial USER_OVERLAP/quota hits
  const memberId = 1001 + (iter % 400);
  const startSlot = 4 + deterministicInt(SEED + 505, iter, 17);
  const baseUrl = APP_URLS[iter % APP_URLS.length];
  const idemKey = `${RUN_TAG}-w-${iter}`;

  const payload = JSON.stringify({
    poolId: key.poolId,
    start: formatSlotStartIso(day, startSlot),
    minutes: 60,
  });

  const holdRes = http.post(`${baseUrl}/v1/reservations`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer member-${memberId}`,
      'Idempotency-Key': idemKey,
    },
    timeout: WRITE_TIMEOUT,
    tags: { endpoint: 'write_hold' },
  });

  if (holdRes.status === 0) {
    writeHoldTimeout.add(1);
    return;
  }

  let parsed = null;
  try {
    parsed = holdRes.json();
  } catch (_) {
    parsed = null;
  }

  if (holdRes.status === 201) {
    writeHoldStatus201.add(1);
    writeHold201Duration.add(holdRes.timings.duration);
    const resId = parsed ? parsed.id : null;
    if (resId !== null && resId !== undefined) {
      const cancelRes = http.post(`${baseUrl}/v1/reservations/${resId}/cancel`, null, {
        headers: {
          Authorization: `Bearer member-${memberId}`,
        },
        timeout: WRITE_TIMEOUT,
        tags: { endpoint: 'write_cancel' },
      });
      if (cancelRes.status === 0) {
        writeCancelTimeout.add(1);
      } else if (cancelRes.status === 200) {
        writeCancelStatus200.add(1);
        writeCancel200Duration.add(cancelRes.timings.duration);
      } else {
        writeCancelStatusOther.add(1);
      }
    }
    return;
  }
  if (holdRes.status === 409) {
    writeHoldStatus409.add(1);
    return;
  }
  if (holdRes.status === 503) {
    writeHoldStatus503.add(1);
    return;
  }
  writeHoldStatusOther.add(1);
}

export function handleSummary(data) {
  return buildSummaryOutput(data, {
    scenario: 'calendar-read',
    run_tag: RUN_TAG,
    bench_days: DAYS,
    read_rate: READ_RATE,
    write_rate: WRITE_RATE,
    duration: DURATION,
    seed: SEED,
    read_timeout: READ_TIMEOUT,
    write_timeout: WRITE_TIMEOUT,
  });
}
