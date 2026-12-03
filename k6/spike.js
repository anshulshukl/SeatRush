import http from "k6/http";
import { check } from "k6";
import {
  BASE_URL,
  bookingSuccesses,
  randomItem,
  recordOutcome,
  setupSeedData,
  vuIpHeader,
} from "./common.js";

export const options = {
  stages: [
    { duration: "10s", target: 5 },
    { duration: "10s", target: 150 },
    { duration: "15s", target: 150 },
    { duration: "10s", target: 5 },
  ],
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
  const seat = randomItem(data.eventSeats[event.id]);
  const ip = vuIpHeader();
  const headers = { "Content-Type": "application/json", "X-Forwarded-For": ip };

  const seatsRes = http.get(`${BASE_URL}/events/${event.id}/seats`, {
    headers,
    tags: { endpoint: "seats" },
  });
  recordOutcome(seatsRes);

  const holdRes = http.post(
    `${BASE_URL}/events/${event.id}/seats/${seat.id}/hold`,
    JSON.stringify({ user_id: user.id, ttl_seconds: 60 }),
    { headers, tags: { endpoint: "hold" } }
  );
  recordOutcome(holdRes);

  if (holdRes.status === 201) {
    const hold = holdRes.json();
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
        headers: { ...headers, "Idempotency-Key": `spike-${hold.id}` },
        tags: { endpoint: "book" },
      }
    );
    recordOutcome(bookRes);
    if (bookRes.status === 201) bookingSuccesses.add(1);
    check(bookRes, { "spike book valid status": (r) => [201, 409, 429, 503].includes(r.status) });
  }
}
