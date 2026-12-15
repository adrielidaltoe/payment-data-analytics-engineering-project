"""The gateway authorizations source: one line per authorization attempt (Source 1).

The payment gateway sends a JSON Lines file every hour, 5 minutes after the
hour it covers, with every attempt of that hour, approved or declined (SRC-F.1).
Each payment of the payments table is one attempt. The files keep the SRC-1.1
columns, under the same names, and drop the hidden ones the business rules added.

A new merchant's first-day authorizations mostly arrive before its onboarding
row in the merchants files (SRC-T.5). No trap makes this: it follows from the
merchant selling from its onboarding time and its record arriving the next
morning.
"""

from collections.abc import Mapping

from corvella.generator.business_rules.payments import PAYMENT_COLUMN_TYPES
from corvella.generator.core.identifiers import SEQUENCE_NUMBER_COLUMN
from corvella.generator.sources.gateway_source import GatewaySource

HIDDEN_PAYMENT_COLUMNS = ("segment", SEQUENCE_NUMBER_COLUMN)
"""The payments table's columns that no authorization file shows."""

AUTHORIZATION_COLUMN_NAMES = tuple(
    column_name
    for column_name in PAYMENT_COLUMN_TYPES
    if column_name not in HIDDEN_PAYMENT_COLUMNS
)
"""The columns of the authorization files, in the spec's order (SRC-1.1)."""


class GatewayAuthorizationsSource(GatewaySource):
    """Writes the gateway authorization files from the payments.

    Example:
        authorizations_source = factory.create("gateway_authorizations")
        source_table = authorizations_source.build_source_table(
            {"payments": payments}
        )
    """

    SOURCE_NAME = "gateway_authorizations"
    ID_COLUMN = "authorization_id"

    @property
    def payment_columns(self) -> Mapping[str, str]:
        """The SRC-1.1 columns, each read from the payments column of the same name."""
        return {column_name: column_name for column_name in AUTHORIZATION_COLUMN_NAMES}

    @property
    def spec_run_volume_rows(self) -> int:
        """SRC-V.1: about 3.65 million authorizations over the spec's 24 months."""
        return 3_650_000
