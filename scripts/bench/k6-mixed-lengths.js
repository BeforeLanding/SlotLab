// Scenario 3: Mixed short & long bookings (1-6 contiguous slots)
// Deterministic fixed sequence keyed by (SEED, iter) so A/B/C receive identical offered lengths & start slots.
// Tracks offered vs 201-accepted counts per duration (len 1..6) to test whether C's hashed start hurts long jobs.

import { sleep } from 'k6';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';
import {
  buildSummaryOutput,
  deterministicInt,
  parseAppUrls,
  postCancel,
  postHold,
  resolveBenchDay,
} from './lib/common.js';

const APP_URLS = parseAppUrls();
const BENCH_DAY = resolveBenchDay();
const RATE = parseInt(__ENV.RATE || '30', 10);
const DURATION = __ENV.DURATION || '180s';
const SEED = parseInt(__ENV.SEED || '20260302', 10);
const CANCEL_DELAY_MS = parseInt(__ENV.CANCEL_DELAY_MS || '500', 10);
const RUN_TAG = __ENV.RUN_TAG || 'mixed';
const PHASE = __ENV.PHASE || 'measure';
const MEMBER_BASE = 1001;
const MEMBER_COUNT = 500;

// Weighted length bucket (20 entries -> 25% 1-slot, 25% 2-slot, 15% 3-slot, 15% 4-slot, 10% 5-slot, 10% 6-slot)
const LENGTH_DISTRIBUTION = [1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 6, 6];

const offeredByLen = {
  1: new Counter('mixed_offered_len_1'),
  2: new Counter('mixed_offered_len_2'),
  3: new Counter('mixed_offered_len_3'),
  4: new Counter('mixed_offered_len_4'),
  5: new Counter('mixed_offered_len_5'),
  6: new Counter('mixed_offered_len_6'),
};

const acceptedByLen = {
  1: new Counter('mixed_accepted_len_1'),
  2: new Counter('mixed_accepted_len_2'),
  3: new Counter('mixed_accepted_len_3'),
  4: new Counter('mixed_accepted_len_4'),
  5: new Counter('mixed_accepted_len_5'),
  6: new Counter('mixed_accepted_len_6'),
};

export const options = {
  scenarios: {
    mixed_length_hold: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(50, RATE * 3),
      maxVUs: Math.max(150, RATE * 5),
      gracefulStop: '5s',
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
  const iter = exec.scenario.iterationInTest;
  const memberId = MEMBER_BASE + (iter % MEMBER_COUNT);
  const nSlots = LENGTH_DISTRIBUTION[deterministicInt(SEED, iter * 2, LENGTH_DISTRIBUTION.length)];
  const maxStartSlot = 24 - nSlots; // inclusive: 0..24-nSlots
  const startSlot = deterministicInt(SEED, iter * 2 + 1, maxStartSlot + 1);
  const targetUrl = APP_URLS[iter % APP_URLS.length];
  const idemKey = `${RUN_TAG}-${PHASE}-${SEED}-${iter}`;

  offeredByLen[nSlots].add(1);
  const hold = postHold(targetUrl, memberId, idemKey, 2, BENCH_DAY, startSlot, nSlots);
  if (hold.status === 201 && hold.id !== null) {
    acceptedByLen[nSlots].add(1);
    if (CANCEL_DELAY_MS > 0) {
      sleep(CANCEL_DELAY_MS / 1000.0);
    }
    const cancelUrl = APP_URLS[(iter + 1) % APP_URLS.length];
    postCancel(cancelUrl, memberId, hold.id);
  }
}

export function handleSummary(data) {
  return buildSummaryOutput(data, {
    scenario: 'mixed-lengths',
    phase: PHASE,
    runTag: RUN_TAG,
    sampleIdemKeys: [
      `${RUN_TAG}-${PHASE}-${SEED}-0`,
      `${RUN_TAG}-${PHASE}-${SEED}-1`,
      `${RUN_TAG}-${PHASE}-${SEED}-2`,
    ],
    benchDay: BENCH_DAY,
    poolId: 2,
    rate: RATE,
    duration: DURATION,
    seed: SEED,
    cancelDelayMs: CANCEL_DELAY_MS,
    lengthDistribution: LENGTH_DISTRIBUTION,
    appUrls: APP_URLS,
  });
}
