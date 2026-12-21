package trip

import "time"

func ValidateRecordedAt(recordedAt, now time.Time) error {
	if recordedAt.IsZero() || recordedAt.After(now.Add(time.Minute)) {
		return invalid("recorded_at", "must be set and no more than one minute ahead")
	}
	return nil
}
