import http from 'k6/http';
import { check, sleep } from 'k6';
export const options = { vus: 5, duration: '30s', thresholds: { http_req_failed: ['rate<0.02'] } };
const base = __ENV.BASE_URL || 'http://localhost:8000';
export default function () {
  const id = __ENV.PRODUCT_ID || 'P100';
  const response = http.get(`${base}/api/products/${id}`);
  check(response, { 'product returned': r => r.status === 200 });
  sleep(0.2);
}
