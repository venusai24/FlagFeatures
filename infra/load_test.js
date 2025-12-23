import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

// Custom metric to track cache hits (simulated by latency < 10ms)
const cacheTrend = new Trend('cache_hit_latency');

export const options = {
  stages: [
    { duration: '10s', target: 50 },  // Ramp up to 50 users
    { duration: '30s', target: 50 },  // Stay at 50 users (Load)
    { duration: '10s', target: 0 },   // Ramp down
  ],
  thresholds: {
    // PASS if 95% of requests are faster than 50ms
    http_req_duration: ['p(95)<50'], 
    // PASS if 99% of requests succeed
    http_req_failed: ['rate<0.01'], 
  },
};

export default function () {
  const url = 'http://localhost:9090/evaluate';
  const payload = JSON.stringify({
    flag_key: 'dark-mode', 
    context: { user_id: `user_${__VU}` } // Unique user per Virtual User
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
  };

  const res = http.post(url, payload, params);

  // Validation: Ensure we get a valid 200 response
  check(res, {
    'is status 200': (r) => r.status === 200,
    'has value': (r) => r.body.includes('value'),
  });

  // Track latency for cache hit analysis
  cacheTrend.add(res.timings.duration);

  sleep(0.1); // Simulate human browse speed (10 requests/sec/user)
}