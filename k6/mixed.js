import http from "k6/http";
import { check, sleep } from "k6";
import {
  BASE_URL,
  bookingSuccesses,
  randomItem,
  recordOutcome,
  setupSeedData,
  vuIpHeader,
} from "./common.js";

export const options = {
  vus: Number(__ENV.VUS || 40),
  duration: __ENV.DURATION || "30s",
  thresholds: {
    seatrush_server_error_rate: ["rate==0"],
  },
};

export function setup() {
  return setupSeedData();
}

export default function (data) {
  const user = randomItem(data.users);
  const event = randomItem(data.events);
  const seats = data.eventSeats[event.id];
  const ip = vuIpHeader();
  const headers = { "Content-Type": "application/json", "X-Forwarded-For": ip };
  const roll = Math.random();

  if (roll < 0.75) {
    const r1 = http.get(`${BASE_URL}/events`, { headers, tags: { endpoint: "events" } });
    const r2 = http.get(`${BASE_URL}/events/${event.id}/seats`, {
      headers,
      tags: { endpoint: "seats" },
    });
    recordOutcome(r1);
    recordOutcome(r2);
    check(r2, { "browse ok": (r) => [200, 429, 503].includes(r.status) });
    sleep(0.05);
    return;
  }

  const seat = randomItem(seats);
  const holdRes = http.post(
    `${BASE_URL}/events/${event.id}/seats/${seat.id}/hold`,
    JSON.stringify({ user_id: user.id, ttl_seconds: 120 }),
    { headers, tags: { endpoint: "hold" } }
  );
  recordOutcome(holdRes);
  if (holdRes.status !== 201) {
    sleep(0.05);
    return;
  }

  const hold = holdRes.json();
  if (roll < 0.9) {
    const delRes = http.del(`${BASE_URL}/holds/${hold.id}?user_id=${user.id}`, null, {
      headers,
      tags: { endpoint: "release_hold" },
    });
    recordOutcome(delRes);
    return;
  }

  const bookRes = http.post(
    `${BASE_URL}/bookings`,
    JSON.stringify({
      user_id: user.id,
      event_id: event.id,
      seat_id: seat.id,
      hold_id: hold.id,
      fencing_token: hold.fencing_token,
    }),
    {
      headers: { ...headers, "Idempotency-Key": `mixed-${hold.id}` },
      tags: { endpoint: "book" },
    }
  );
  recordOutcome(bookRes);
  if (bookRes.status === 201) bookingSuccesses.add(1);
}
