"""The delivery shares the four gateway sources have in common.

Authorizations, captures, voids and refunds come from the same payment gateway,
so their files are late, and their events resent, at the same rates. Each share
is written here once and imported by every gateway source's builder, so no
gateway source imports another.
"""

GATEWAY_LATE_FILE_SHARE = 0.005
"""The share of each gateway source's hourly files that arrive 1 to 48 hours late
(SRC-B.5)."""

GATEWAY_RESEND_SHARE = 0.001
"""The share of each gateway source's events sent again in a later file (SRC-T.1)."""
