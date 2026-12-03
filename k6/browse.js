import http from "k6/http";
import { check, sleep } from "k6";
import { BASE_URL, randomItem, recordOutcome, setupSeedData, vuIpHeader } from "./common.js";

export const options = {
  vus: Number(__ENV.VUS || 50),
  duration: __ENV.DURATION || "30s",
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<250"],
  },
};

export function setup() {
  return setupSeedData();
}

export default function (data) {
  const headers = { "X-Forwarded-For": vuIpHeader() };
  const eventsRes = http.get(`${BASE_URL}/events`, { headers, tags: { endpoint: "events" } });
  check(eventsRes, { "GET /events 200": (r) => r.status === 200 });
  recordOutcome(eventsRes);

  const ev = randomItem(data.events);
  const seatsRes = http.get(`${BASE_URL}/events/${ev.id}/seats`, {
    headers,
    tags: { endpoint: "seats" },
  });
  check(seatsRes, { "GET /seats 200": (r) => r.status === 200 });
  recordOutcome(seatsRes);

  sleep(0.05);
}
