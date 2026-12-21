from datetime import datetime, timedelta


class SignalValidator:
    @staticmethod
    def age_seconds(value: object, *, now: datetime) -> float | None:
        if not isinstance(value, str):
            return None

        try:
            created_at = datetime.fromisoformat(value)
        except ValueError:
            return None

        if created_at.utcoffset() != timedelta(0) or created_at > now:
            return None

        return (now - created_at).total_seconds()
