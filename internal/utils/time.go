package utils

import (
	"context"
	"fmt"
	"time"
)

// FormatDuration formats a duration in a human-readable format
//
// Params:
// - duration: the duration to format
//
// Return:
// - string: the formatted duration string
func FormatDuration(duration time.Duration) string {
	if duration < time.Second {
		return fmt.Sprintf("%dms", duration.Milliseconds())
	}
	if duration < time.Minute {
		return fmt.Sprintf("%.1fs", duration.Seconds())
	}
	if duration < time.Hour {
		minutes := int(duration.Minutes())
		seconds := int(duration.Seconds()) % 60
		return fmt.Sprintf("%dm %ds", minutes, seconds)
	}

	hours := int(duration.Hours())
	minutes := int(duration.Minutes()) % 60
	return fmt.Sprintf("%dh %dm", hours, minutes)
}

// ParseDuration parses a duration string with support for custom formats
//
// Params:
// - s: the duration string to parse
//
// Return:
// - time.Duration: the parsed duration
// - error: any parsing error
func ParseDuration(s string) (time.Duration, error) {
	// Try standard duration parsing first
	if duration, err := time.ParseDuration(s); err == nil {
		return duration, nil
	}

	// Try custom formats
	switch s {
	case "1s", "1 second":
		return time.Second, nil
	case "1m", "1 minute":
		return time.Minute, nil
	case "1h", "1 hour":
		return time.Hour, nil
	case "1d", "1 day":
		return 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("unable to parse duration: %s", s)
	}
}

// IsExpired checks if a timestamp has expired relative to a given duration
//
// Params:
// - timestamp: the timestamp to check
// - maxAge: the maximum age allowed
//
// Return:
// - bool: true if the timestamp has expired, false otherwise
func IsExpired(timestamp time.Time, maxAge time.Duration) bool {
	return time.Since(timestamp) > maxAge
}

// GetTimeWindow returns a time window around the given time
//
// Params:
// - center: the center time of the window
// - window: the window duration
//
// Return:
// - time.Time: the start of the window
// - time.Time: the end of the window
func GetTimeWindow(center time.Time, window time.Duration) (time.Time, time.Time) {
	halfWindow := window / 2
	start := center.Add(-halfWindow)
	end := center.Add(halfWindow)
	return start, end
}

// RoundToNearest rounds a time to the nearest interval
//
// Params:
// - t: the time to round
// - interval: the interval to round to
//
// Return:
// - time.Time: the rounded time
func RoundToNearest(t time.Time, interval time.Duration) time.Time {
	if interval <= 0 {
		return t
	}

	// Convert to nanoseconds for precision
	ns := t.UnixNano()
	intervalNs := interval.Nanoseconds()

	// Round to nearest interval
	roundedNs := (ns + intervalNs/2) / intervalNs * intervalNs

	return time.Unix(0, roundedNs)
}

// TruncateToInterval truncates a time to the nearest interval boundary
//
// Params:
// - t: the time to truncate
// - interval: the interval to truncate to
//
// Return:
// - time.Time: the truncated time
func TruncateToInterval(t time.Time, interval time.Duration) time.Time {
	if interval <= 0 {
		return t
	}

	// Convert to nanoseconds for precision
	ns := t.UnixNano()
	intervalNs := interval.Nanoseconds()

	// Truncate to interval boundary
	truncatedNs := ns / intervalNs * intervalNs

	return time.Unix(0, truncatedNs)
}

// CalculateETA calculates the estimated time of arrival based on progress
//
// Params:
// - startTime: the start time of the operation
// - progress: the current progress (0.0 to 1.0)
//
// Return:
// - time.Time: the estimated time of arrival
func CalculateETA(startTime time.Time, progress float64) time.Time {
	if progress <= 0 {
		return time.Time{} // Return zero time if no progress
	}

	elapsed := time.Since(startTime)
	estimatedTotal := time.Duration(float64(elapsed) / progress)
	remaining := estimatedTotal - elapsed

	return time.Now().Add(remaining)
}

// IsWithinTimeWindow checks if a time is within a specified window
//
// Params:
// - t: the time to check
// - start: the start of the window
// - end: the end of the window
//
// Return:
// - bool: true if the time is within the window, false otherwise
func IsWithinTimeWindow(t, start, end time.Time) bool {
	return !t.Before(start) && !t.After(end)
}

// GetTimeRanges generates time ranges for a given period
//
// Params:
// - start: the start time
// - end: the end time
// - interval: the interval for each range
//
// Return:
// - []time.Time: slice of time boundaries
func GetTimeRanges(start, end time.Time, interval time.Duration) []time.Time {
	if interval <= 0 || start.After(end) {
		return nil
	}

	var ranges []time.Time
	current := start

	for !current.After(end) {
		ranges = append(ranges, current)
		current = current.Add(interval)
	}

	// Add the end time if it's not already included
	if len(ranges) > 0 && ranges[len(ranges)-1].Before(end) {
		ranges = append(ranges, end)
	}

	return ranges
}

// SleepWithContext sleeps for the specified duration or until context is cancelled
//
// Params:
// - ctx: the context for cancellation
// - duration: the duration to sleep
//
// Return:
// - error: context cancellation error if cancelled, nil otherwise
func SleepWithContext(ctx context.Context, duration time.Duration) error {
	select {
	case <-time.After(duration):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
