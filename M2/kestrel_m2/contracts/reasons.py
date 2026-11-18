"""The same closed rejection enum and priority as M1."""
from enum import StrEnum

from kestrel_clean.config import REJECT_REASONS

RejectReason = StrEnum("RejectReason", {reason: reason for reason in REJECT_REASONS})


def first_reason(reasons) -> str | None:
    """Choose one record's highest-priority reason; reject unknown reasons."""
    candidates = {RejectReason(reason).value for reason in reasons}
    return next((reason for reason in REJECT_REASONS if reason in candidates), None)
