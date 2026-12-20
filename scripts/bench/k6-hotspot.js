// Scenario 1: Single-card hotspot correctness sprint
// 100 distinct members simultaneously contend for Pool 1 Card 11 slots 4..5 (10:00-11:00+08:00).
// Correctness-only sprint (run across 30 fresh DB rounds by run-bench.ps1).

import {
  buildSummaryOutput,
  parseAppUrls,
  postHold,
  resolveBenchDay,
} from './lib/common.js';

const APP_URLS = parseAppUrls();
const BENCH_DAY = resolveBenchDay();
const ROUND_ID = __ENV.ROUND_ID || '1';
const RUN_TAG = __ENV.RUN_TAG || 'hotspot';

export const options = {
  scenarios: {
    hotspot_burst: {
      executor: 'per-vu-iterations',
      vus: 100,
      iterations: 1,
      maxDuration: '45s',
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'count'],
};

export default function () {
  const vuIndex = __VU - 1; // 0..99
  const memberId = 1001 + vuIndex;
  const targetUrl = APP_URLS[vuIndex % APP_URLS.length];
  const idemKey = `${RUN_TAG}-r${ROUND_ID}-m${memberId}`;

  postHold(targetUrl, memberId, idemKey, 1, BENCH_DAY, 4, 2);
}

export function handleSummary(data) {
  return buildSummaryOutput(data, {
    scenario: 'hotspot',
    benchDay: BENCH_DAY,
    roundId: ROUND_ID,
    runTag: RUN_TAG,
    sampleIdemKeys: [`${RUN_TAG}-r${ROUND_ID}-m1001`, `${RUN_TAG}-r${ROUND_ID}-m1002`, `${RUN_TAG}-r${ROUND_ID}-m1003`],
    poolId: 1,
    vus: 100,
    appUrls: APP_URLS,
  });
}
