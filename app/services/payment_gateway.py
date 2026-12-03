import asyncio
import random
import uuid
from dataclasses import dataclass

from app.core.config import settings


class TransientGatewayError(Exception):
    """Retryable payment gateway failure (timeout, 503, network blip)."""


class PermanentPaymentError(Exception):
    """Non-retryable payment decline (insufficient funds, invalid card)."""


@dataclass(frozen=True)
class GatewayChargeResult:
    gateway_ref: str
    was_late_webhook: bool


class SimulatedPaymentGateway:
    """Configurable async payment gateway simulator for local runs and chaos/load tests."""

    def __init__(
        self,
        *,
        min_delay_ms: int | None = None,
        max_delay_ms: int | None = None,
        failure_rate: float | None = None,
        transient_error_rate: float = 0.0,
        late_webhook_rate: float | None = None,
        late_webhook_delay_ms: int | None = None,
    ) -> None:
        self.min_delay_ms = (
            min_delay_ms if min_delay_ms is not None else settings.payment_gateway_min_delay_ms
        )
        self.max_delay_ms = (
            max_delay_ms if max_delay_ms is not None else settings.payment_gateway_max_delay_ms
        )
        self.failure_rate = (
            failure_rate if failure_rate is not None else settings.payment_failure_rate
        )
        self.transient_error_rate = transient_error_rate
        self.late_webhook_rate = (
            late_webhook_rate
            if late_webhook_rate is not None
            else settings.payment_late_webhook_rate
        )
        self.late_webhook_delay_ms = (
            late_webhook_delay_ms
            if late_webhook_delay_ms is not None
            else settings.payment_late_webhook_delay_ms
        )

    async def charge(self, *, payment_id: uuid.UUID, amount_cents: int) -> GatewayChargeResult:
        """Simulate processing a charge with configurable latency, failures, and late webhooks."""
        delay_ms = random.randint(self.min_delay_ms, max(self.min_delay_ms, self.max_delay_ms))
        was_late = random.random() < self.late_webhook_rate
        if was_late:
            delay_ms += self.late_webhook_delay_ms

        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

        if random.random() < self.transient_error_rate:
            raise TransientGatewayError(f"Simulated gateway timeout for payment {payment_id}")

        if random.random() < self.failure_rate:
            raise PermanentPaymentError(f"Simulated card decline for payment {payment_id}")

        return GatewayChargeResult(
            gateway_ref=f"sim-gw-{uuid.uuid4().hex[:12]}",
            was_late_webhook=was_late,
        )

    async def refund(
        self,
        *,
        gateway_ref: str,
        amount_cents: int,
        reason: str,
    ) -> str:
        """Simulate an automatic compensating refund on the payment gateway."""
        await asyncio.sleep(0.005)
        return f"sim-refund-{gateway_ref}"
