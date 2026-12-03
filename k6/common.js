import http from "k6/http";
import { check } from "k6";
import { Counter, Rate } from "k6/metrics";

http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429, 503));

export const BASE_URL = __ENV.BASE_URL || "http://localhost:8000";

export const conflictRate = new Rate("seatrush_conflict_rate");
export const rateLimitedRate = new Rate("seatrush_rate_limited_rate");
export const serverErrorRate = new Rate("seatrush_server_error_rate");
export const bookingSuccesses = new Counter("seatrush_booking_successes");

export function setupSeedData() {
  const usersRes = http.get(`${BASE_URL}/users?limit=200`);
  check(usersRes, { "seed users 200": (r) => r.status === 200 });
  const users = usersRes.json();

  const eventsRes = http.get(`${BASE_URL}/events`);
  check(eventsRes, { "seed events 200": (r) => r.status === 200 });
  const events = eventsRes.json();

  const eventSeats = {};
  for (const ev of events) {
    const seatsRes = http.get(`${BASE_URL}/events/${ev.id}/seats`);
    check(seatsRes, { "seed seats 200": (r) => r.status === 200 });
    eventSeats[ev.id] = seatsRes.json();
  }

  return { users, events, eventSeats };
}

export function randomItem(items) {
  return items[Math.floor(Math.random() * items.length)];
}

export function vuIpHeader() {
  const octet3 = Math.floor((__VU - 1) / 250) + 1;
  const octet4 = ((__VU - 1) % 250) + 1;
  return `10.10.${octet3}.${octet4}`;
}

export function recordOutcome(res) {
  conflictRate.add(res.status === 409);
  rateLimitedRate.add(res.status === 429 || res.status === 503);
  serverErrorRate.add(res.status >= 500 && res.status !== 503);
}
