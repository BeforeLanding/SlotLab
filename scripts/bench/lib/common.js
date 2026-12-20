import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

export const hold201Duration = new Trend('hold_201_duration', true);
export const holdStatus201 = new Counter('hold_status_201');
export const holdStatus200 = new Counter('hold_status_200');
export const holdStatus409NoCard = new Counter('hold_status_409_no_card');
export const holdStatus409Other = new Counter('hold_status_409_other');
export const holdStatus503 = new Counter('hold_status_503');
export const holdStatusOther = new Counter('hold_status_other');
export const holdTimeout = new Counter('hold_timeout');

export const cancelDuration = new Trend('cancel_duration', true);
export const cancel200 = new Counter('cancel_200');
export const cancelOther = new Counter('cancel_other');

export function parseAppUrls() {
  const raw = __ENV.APP_URLS || 'http://app1:8080,http://app2:8080';
  return raw.split(',').map((s) => s.trim().replace(/\/+$/, '')).filter(Boolean);
}

export function resolveBenchDay() {
  if (__ENV.BENCH_DAY && __ENV.BENCH_DAY.trim() !== '') {
    return __ENV.BENCH_DAY.trim();
  }
  const nowUtcMs = Date.now();
  const shanghaiTomorrow = new Date(nowUtcMs + (8 + 24) * 3600 * 1000);
  const y = shanghaiTomorrow.getUTCFullYear();
  const m = String(shanghaiTomorrow.getUTCMonth() + 1).padStart(2, '0');
  const d = String(shanghaiTomorrow.getUTCDate()).padStart(2, '0');
  return `${y}-${m}-${d}`;
}

export function formatSlotStartIso(serviceDay, slotNo) {
  const totalMinutes = 8 * 60 + slotNo * 30;
  const hh = String(Math.floor(totalMinutes / 60)).padStart(2, '0');
  const mm = String(totalMinutes % 60).padStart(2, '0');
  return `${serviceDay}T${hh}:${mm}:00+08:00`;
}

// Deterministic 32-bit mix (Mulberry32 step) keyed by (seed, index) so A/B/C get identical sequences
export function deterministicUint32(seed, index) {
  let t = ((seed >>> 0) + Math.imul((index + 1) >>> 0, 0x6d2b79f5)) >>> 0;
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0);
}

export function deterministicInt(seed, index, bound) {
  return deterministicUint32(seed, index) % bound;
}

export function postHold(baseUrl, memberId, idemKey, poolId, serviceDay, startSlot, nSlots) {
  const payload = JSON.stringify({
    poolId,
    start: formatSlotStartIso(serviceDay, startSlot),
    minutes: nSlots * 30,
  });
  const params = {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer member-${memberId}`,
      'Idempotency-Key': idemKey,
    },
    timeout: __ENV.HTTP_TIMEOUT || '15s',
    tags: { endpoint: 'hold' },
  };
  const res = http.post(`${baseUrl}/v1/reservations`, payload, params);

  if (res.status === 0) {
    holdTimeout.add(1);
    return { status: 0, id: null, cardId: null, code: 'TIMEOUT' };
  }

  let parsed = null;
  try {
    parsed = res.json();
  } catch (_) {
    parsed = null;
  }

  if (res.status === 201) {
    holdStatus201.add(1);
    hold201Duration.add(res.timings.duration);
    return {
      status: 201,
      id: parsed ? parsed.id : null,
      cardId: parsed ? parsed.cardId : null,
      code: null,
    };
  }
  if (res.status === 200) {
    holdStatus200.add(1);
    return { status: 200, id: parsed ? parsed.id : null, cardId: parsed ? parsed.cardId : null, code: null };
  }
  if (res.status === 409) {
    const code = parsed && parsed.code ? String(parsed.code) : 'CONFLICT';
    if (code === 'NO_CONTIGUOUS_CARD') {
      holdStatus409NoCard.add(1);
    } else {
      holdStatus409Other.add(1);
    }
    return { status: 409, id: null, cardId: null, code };
  }
  if (res.status === 503) {
    holdStatus503.add(1);
    return { status: 503, id: null, cardId: null, code: parsed && parsed.code ? String(parsed.code) : 'RESOURCE_BUSY' };
  }
  holdStatusOther.add(1);
  return { status: res.status, id: null, cardId: null, code: parsed && parsed.code ? String(parsed.code) : 'OTHER' };
}

export function postCancel(baseUrl, memberId, reservationId) {
  const params = {
    headers: {
      Authorization: `Bearer member-${memberId}`,
    },
    timeout: __ENV.HTTP_TIMEOUT || '15s',
    tags: { endpoint: 'cancel' },
  };
  const res = http.post(`${baseUrl}/v1/reservations/${reservationId}/cancel`, null, params);
  cancelDuration.add(res.timings.duration);
  if (res.status === 200) {
    cancel200.add(1);
  } else {
    cancelOther.add(1);
  }
  return res.status;
}

export function buildSummaryOutput(data, extraMeta) {
  const outPath = __ENV.SUMMARY_OUT || '/out/k6-summary.json';
  const payload = Object.assign({}, data, { slotlab_meta: extraMeta });
  const outputs = { stdout: '' };
  outputs[outPath] = JSON.stringify(payload, null, 2);
  return outputs;
}
