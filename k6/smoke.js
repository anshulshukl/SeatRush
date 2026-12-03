import http from "k6/http";
import { check } from "k6";
import { BASE_URL, randomItem, recordOutcome, setupSeedData, vuIpHeader } from "./common.js";

export const options = {
  vus: 5,
  duration: "10s",
  thresholds: {
    http_req_failed: ["rate<0.05"],
    seatrush_server_error_rate: ["rate==0"],
  },
};

export function setup() {
  return setupSeedData();
}

export default function (data) {
  const ip = vuIpHeader();
  const headers = { "Content-Type": "application/json", "X-Forwarded-For": ip };
  const ev = randomItem(data.events);
  const user = randomItem(data.users);
  const seat = randomItem(data.eventSeats[ev.id]);

  const evRes = http.get(`${BASE_URL}/events`, { headers });
  recordOutcome(evRes);
  check(evRes, { "smoke events 200": (r) => r.status === 200 });

  const holdRes = http.post(
    `${BASE_URL}/events/${ev.id}/seats/${seat.id}/hold`,
    JSON.stringify({ user_id: user.id, ttl_seconds: 60 }),
    { headers }
  );
  recordOutcome(holdRes);
  check(holdRes, {
    "smoke hold expected": (r) => [201, 409, 429].includes(r.status),
  });

  if (holdRes.status === 201) {
    const hold = holdRes.json();
    const bookRes = http.post(
      `${BASE_URL}/bookings`,
      JSON.stringify({
        user_id: user.id,
        event_id: ev.id,
        seat_id: seat.id,
        hold_id: hold.id,
        fencing_token: hold.fencing_token,
      }),
      { headers: { ...headers, "Idempotency-Key": `smoke-${hold.id}` } }
    );
    recordOutcome(bookRes);
    check(bookRes, {
      "smoke book expected": (r) => [201, 409, 429].includes(r.status),
    });
  }
}
