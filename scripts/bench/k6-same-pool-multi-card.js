// Scenario 2: Same-pool 4-card parallel workload
// Tomorrow, Pool 2 (4 cards), distinct rotating members, dispersed 1-slot requests at fixed arrival rate,
// followed by delayed async-like cancel (default 200ms) so capacity does not saturate into all-409.

import { sleep } from 'k6';
import exec from 'k6/execution';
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
const SEED = parseInt(__ENV.SEED || '20260301', 10);
const CANCEL_DELAY_MS = parseInt(__ENV.CANCEL_DELAY_MS || '200', 10);
const RUN_TAG = __ENV.RUN_TAG || 'multicard';
const PHASE = __ENV.PHASE || 'measure';
const MEMBER_BASE = 1001;
const MEMBER_COUNT = 500;

export const options = {
  scenarios: {
    multi_card_hold: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(40, RATE * 2),
      maxVUs: Math.max(120, RATE * 4),
      gracefulStop: '5s',
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
  const iter = exec.scenario.iterationInTest;
  const memberId = MEMBER_BASE + (iter % MEMBER_COUNT);
  const startSlot = deterministicInt(SEED, iter, 24); // uniform across 0..23
  const targetUrl = APP_URLS[iter % APP_URLS.length];
  const idemKey = `${RUN_TAG}-${PHASE}-${SEED}-${iter}`;

  const hold = postHold(targetUrl, memberId, idemKey, 2, BENCH_DAY, startSlot, 1);
  if (hold.status === 201 && hold.id !== null) {
    if (CANCEL_DELAY_MS > 0) {
      sleep(CANCEL_DELAY_MS / 1000.0);
    }
    const cancelUrl = APP_URLS[(iter + 1) % APP_URLS.length];
    postCancel(cancelUrl, memberId, hold.id);
  }
}

export function handleSummary(data) {
  return buildSummaryOutput(data, {
    scenario: 'same-pool-multi-card',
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
    appUrls: APP_URLS,
  });
}
