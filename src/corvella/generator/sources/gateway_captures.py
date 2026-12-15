"""The gateway captures source: one line per capture (Source 2).

A capture is the merchant confirming it wants to collect an authorized amount.
Each payment with a capture in the payments table is one line, including the
payments voided after capture: the capture happened, and the void names it
(decision C1 of task 18). The file's `event_ts` is the capture's time.
"""

from collections.abc import Mapping

from corvella.generator.sources.gateway_source import EVENT_TIME_COLUMN, GatewaySource

CAPTURE_PAYMENT_COLUMNS = {
    "capture_id": "capture_id",
    "payment_id": "payment_id",
    "authorization_id": "authorization_id",
    EVENT_TIME_COLUMN: "capture_ts",
    "captured_amount": "captured_amount",
    "capture_type": "capture_type",
    "batch_id": "batch_id",
}
"""The SRC-2.1 columns, in the spec's order, with the payments column of each."""


class GatewayCapturesSource(GatewaySource):
    """Writes the gateway capture files from the payments.

    Example:
        captures_source = factory.create("gateway_captures")
        source_table = captures_source.build_source_table({"payments": payments})
    """

    SOURCE_NAME = "gateway_captures"
    ID_COLUMN = "capture_id"

    @property
    def payment_columns(self) -> Mapping[str, str]:
        """The SRC-2.1 columns; `event_ts` is read from `capture_ts`."""
        return CAPTURE_PAYMENT_COLUMNS

    @property
    def spec_run_volume_rows(self) -> int:
        """SRC-V.1: about 3.3 million captures over the spec's 24 months."""
        return 3_300_000
