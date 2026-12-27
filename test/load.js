// Sends the traffic of people watching clips, at a fixed rate that does not slow
// down when the server does. Run it through test/bench.sh.
import http from 'k6/http'
import { Counter } from 'k6/metrics'

const seed = JSON.parse(open(__ENV.SEED))
const base = __ENV.BASE_URL || 'http://localhost:8080'
const rate = Number(__ENV.RATE)
const routes = ['trending', 'recent', 'clip', 'view', 'mine']

export const options = {
  scenarios: {
    mix: { executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration: __ENV.DURATION || '20s', preAllocatedVUs: Math.max(50, rate / 5), maxVUs: 2000 },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  // Never fails the run; naming the routes makes k6 report each one.
  thresholds: Object.fromEntries(routes.map((r) => [`http_req_duration{name:${r}}`, ['max>=0']])),
}

// One counter for each kind of failure. Status 0 means that no answer came.
const failures = Object.fromEntries([0, 401, 429, 500, 503, 504].map((s) => [s, new Counter(`failed_${s}`)]))
const otherFailures = new Counter('failed_other')

const pick = (list) => list[Math.floor(Math.random() * list.length)]
const byte = () => Math.floor(Math.random() * 254) + 1

export default function () {
  // Every request comes from another address, as from many visitors. Otherwise
  // this would only measure the rate limiter, which stays on.
  const headers = { 'X-Real-IP': `10.${byte()}.${byte()}.${byte()}` }
  const p = Math.random()
  let res
  if (p < 0.45) res = http.get(`${base}/v1/feed/trending`, { headers, tags: { name: 'trending' } })
  else if (p < 0.65) res = http.get(`${base}/v1/feed/recent`, { headers, tags: { name: 'recent' } })
  else if (p < 0.85) res = http.get(`${base}/v1/clips/${pick(seed.clips)}`, { headers, tags: { name: 'clip' } })
  else if (p < 0.95) res = http.post(`${base}/v1/clips/${pick(seed.clips)}/views`, null, { headers, tags: { name: 'view' } })
  else res = http.get(`${base}/v1/clips`, { headers: { ...headers, Authorization: `Bearer ${pick(seed.tokens)}` }, tags: { name: 'mine' } })
  if (res.status !== 200 && res.status !== 204) (failures[res.status] || otherFailures).add(1)
}

export function handleSummary({ metrics: m }) {
  const times = (x) => (x ? [x.values.med, x.values['p(95)'], x.values['p(99)']].map((v) => Number(v.toFixed(1))) : null)
  const out = {
    wanted: rate,
    served: Math.round(m.http_reqs.values.rate),
    failed: Object.fromEntries(Object.keys(m).filter((k) => k.startsWith('failed_')).map((k) => [k.slice(7), m[k].values.count])),
    unsent: m.dropped_iterations ? m.dropped_iterations.values.count : 0, // k6 could not keep up
    all: times(m.http_req_duration),
    ...Object.fromEntries(routes.map((r) => [r, times(m[`http_req_duration{name:${r}}`])])),
  }
  return { stdout: JSON.stringify(out) + '\n' }
}
