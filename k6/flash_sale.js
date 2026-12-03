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

const HOT_SEATS = Number(__ENV.HOT_SEATS || 10);
const DIRECT_BOOK = __ENV.DIRECT_BOOK === "true";

export const options = {
  vus: Number(__ENV.VUS || 100),
  duration: __ENV.DURATION || "20s",
  thresholds: {
    seatrush_server_error_rate: ["rate==0"],
  },
};

export function setup() {
  return setupSeedData();
}

export default function (data) {
  const user = randomItem(data.users);
  const event = data.events[0];
  const hotPool = data.eventSeats[event.id].slice(0, HOT_SEATS);
  const seat = randomItem(hotPool);
  const ip = vuIpHeader();

  if (DIRECT_BOOK) {
    const res = http.post(
      `${BASE_URL}/bookings`,
      JSON.stringify({ user_id: user.id, event_id: event.id, seat_id: seat.id }),
      {
        headers: {
          "Content-Type": "application/json",
          "X-Forwarded-For": ip,
          "Idempotency-Key": `flash-${__VU}-${__ITER}-${Date.now()}`,
        },
        tags: { endpoint: "book_direct" },
      }
    );
    recordOutcome(res);
    if (res.status === 201) bookingSuccesses.add(1);
    check(res, { "direct book expected status": (r) => [201, 409, 429, 503].includes(r.status) });
    return;
  }

  const holdRes = http.post(
    `${BASE_URL}/events/${event.id}/seats/${seat.id}/hold`,
    JSON.stringify({ user_id: user.id, ttl_seconds: 120 }),
    {
      headers: { "Content-Type": "application/json", "X-Forwarded-For": ip },
      tags: { endpoint: "hold" },
    }
  );
  recordOutcome(holdRes);
  check(holdRes, { "hold expected status": (r) => [201, 409, 429, 503].includes(r.status) });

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
        headers: {
          "Content-Type": "application/json",
          "X-Forwarded-For": ip,
          "Idempotency-Key": `flash-hold-${hold.id}`,
        },
        tags: { endpoint: "book" },
      }
    );
    recordOutcome(bookRes);
    if (bookRes.status === 201) bookingSuccesses.add(1);
    check(bookRes, { "book expected status": (r) => [201, 409, 429, 503].includes(r.status) });
  }
}
