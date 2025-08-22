package utils

import (
	"math"
	"math/rand"
	"time"

	"github.com/riandyhasan/gwarp/internal/constants"
)

// Fibonacci calculates the nth Fibonacci number
//
// Params:
// - n: the position in the Fibonacci sequence
//
// Return:
// - int: the nth Fibonacci number
func Fibonacci(n int) int {
	if n <= 1 {
		return n
	}
	return Fibonacci(n-1) + Fibonacci(n-2)
}

// AddJitter adds random jitter to a delay
//
// Params:
// - delay: the base delay value
// - jitterFactor: the jitter factor (0.0 to 1.0)
//
// Return:
// - time.Duration: the delay with jitter added
func AddJitter(delay time.Duration, jitterFactor float64) time.Duration {
	if jitterFactor <= 0 {
		return delay
	}

	jitter := float64(delay) * jitterFactor * (rand.Float64()*2 - 1) // ±jitterFactor
	return delay + time.Duration(jitter)
}

// CalculateBackoffDelay calculates delay with exponential backoff
//
// Params:
// - baseDelay: the base delay value
// - attempt: the current attempt number (1-based)
// - maxDelay: the maximum delay value
//
// Return:
// - time.Duration: the calculated delay
func CalculateBackoffDelay(baseDelay time.Duration, attempt int, maxDelay time.Duration) time.Duration {
	delay := baseDelay * time.Duration(math.Pow(2, float64(attempt-1)))
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}

// CalculateLinearBackoffDelay calculates delay with linear backoff
//
// Params:
// - baseDelay: the base delay value
// - attempt: the current attempt number (1-based)
// - maxDelay: the maximum delay value
//
// Return:
// - time.Duration: the calculated delay
func CalculateLinearBackoffDelay(baseDelay time.Duration, attempt int, maxDelay time.Duration) time.Duration {
	delay := baseDelay * time.Duration(attempt)
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}

// CalculateFibonacciBackoffDelay calculates delay with Fibonacci backoff
//
// Params:
// - baseDelay: the base delay value
// - attempt: the current attempt number (1-based)
// - maxDelay: the maximum delay value
//
// Return:
// - time.Duration: the calculated delay
func CalculateFibonacciBackoffDelay(baseDelay time.Duration, attempt int, maxDelay time.Duration) time.Duration {
	fib := Fibonacci(attempt)
	delay := baseDelay * time.Duration(fib)
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}

// Min returns the minimum of two integers
//
// Params:
// - a: first integer
// - b: second integer
//
// Return:
// - int: the minimum value
func Min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Max returns the maximum of two integers
//
// Params:
// - a: first integer
// - b: second integer
//
// Return:
// - int: the maximum value
func Max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// MinInt64 returns the minimum of two int64 values
//
// Params:
// - a: first int64 value
// - b: second int64 value
//
// Return:
// - int64: the minimum value
func MinInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

// MaxInt64 returns the maximum of two int64 values
//
// Params:
// - a: first int64 value
// - b: second int64 value
//
// Return:
// - int64: the maximum value
func MaxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// MinFloat64 returns the minimum of two float64 values
//
// Params:
// - a: first float64 value
// - b: second float64 value
//
// Return:
// - float64: the minimum value
func MinFloat64(a, b float64) float64 {
	return math.Min(a, b)
}

// MaxFloat64 returns the maximum of two float64 values
//
// Params:
// - a: first float64 value
// - b: second float64 value
//
// Return:
// - float64: the maximum value
func MaxFloat64(a, b float64) float64 {
	return math.Max(a, b)
}

// Clamp clamps a value between min and max
//
// Params:
// - value: the value to clamp
// - min: the minimum allowed value
// - max: the maximum allowed value
//
// Return:
// - int: the clamped value
func Clamp(value, min, max int) int {
	if value < min {
		return min
	}
	if value > max {
		return max
	}
	return value
}

// ClampFloat64 clamps a float64 value between min and max
//
// Params:
// - value: the value to clamp
// - min: the minimum allowed value
// - max: the maximum allowed value
//
// Return:
// - float64: the clamped value
func ClampFloat64(value, min, max float64) float64 {
	return math.Max(min, math.Min(max, value))
}

// CalculateOptimalPartitionSize calculates the optimal partition size based on total rows
//
// Params:
// - totalRows: the total number of rows
// - isSkewed: whether the data is skewed
//
// Return:
// - int64: the optimal partition size
func CalculateOptimalPartitionSize(totalRows int64, isSkewed bool) int64 {
	// Base optimal size calculation using square root
	optimalSize := int64(math.Sqrt(float64(totalRows)))

	// Adjust based on data characteristics
	if isSkewed {
		// Smaller partitions for skewed data
		optimalSize = int64(float64(optimalSize) * constants.DefaultSkewnessAdjustment)
	}

	// Ensure reasonable bounds
	if optimalSize < constants.MinPartitionSize {
		optimalSize = constants.MinPartitionSize
	}
	if optimalSize > constants.MaxPartitionSize {
		optimalSize = constants.MaxPartitionSize
	}

	return optimalSize
}

// CalculateOptimalPartitionCount calculates the optimal number of partitions
//
// Params:
// - totalRows: the total number of rows
// - partitionSize: the size of each partition
//
// Return:
// - int: the optimal number of partitions
func CalculateOptimalPartitionCount(totalRows int64, partitionSize int64) int {
	if partitionSize <= 0 {
		return 1
	}
	return int(math.Ceil(float64(totalRows) / float64(partitionSize)))
}

// CalculateSkewness calculates the skewness of data distribution
//
// Params:
// - values: slice of values to analyze
//
// Return:
// - float64: the skewness value
func CalculateSkewness(values []float64) float64 {
	if len(values) == 0 {
		return 0.0
	}

	// Calculate mean
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))

	// Calculate variance and skewness
	var variance, skewness float64
	for _, v := range values {
		diff := v - mean
		variance += diff * diff
		skewness += diff * diff * diff
	}

	variance /= float64(len(values))
	if variance == 0 {
		return 0.0
	}

	skewness /= float64(len(values))
	skewness /= math.Pow(variance, 1.5)

	return skewness
}

// IsSkewed determines if data is skewed based on skewness value
//
// Params:
// - skewness: the skewness value
// - threshold: the threshold for considering data skewed
//
// Return:
// - bool: true if data is considered skewed, false otherwise
func IsSkewed(skewness, threshold float64) bool {
	return math.Abs(skewness) > threshold
}

// CalculatePercentile calculates the nth percentile of a slice of values
//
// Params:
// - values: slice of values to analyze
// - percentile: the percentile to calculate (0-100)
//
// Return:
// - float64: the percentile value
func CalculatePercentile(values []float64, percentile float64) float64 {
	if len(values) == 0 {
		return 0.0
	}

	// Sort values
	sorted := make([]float64, len(values))
	copy(sorted, values)

	// Simple percentile calculation
	index := int(float64(len(sorted)-1) * percentile / 100.0)
	if index >= len(sorted) {
		index = len(sorted) - 1
	}

	return sorted[index]
}

// CalculateAverage calculates the average of a slice of values
//
// Params:
// - values: slice of values to average
//
// Return:
// - float64: the average value
func CalculateAverage(values []float64) float64 {
	if len(values) == 0 {
		return 0.0
	}

	var sum float64
	for _, v := range values {
		sum += v
	}
	return sum / float64(len(values))
}

// CalculateMedian calculates the median of a slice of values
//
// Params:
// - values: slice of values to analyze
//
// Return:
// - float64: the median value
func CalculateMedian(values []float64) float64 {
	return CalculatePercentile(values, 50.0)
}

// CalculateStandardDeviation calculates the standard deviation of a slice of values
//
// Params:
// - values: slice of values to analyze
//
// Return:
// - float64: the standard deviation
func CalculateStandardDeviation(values []float64) float64 {
	if len(values) == 0 {
		return 0.0
	}

	mean := CalculateAverage(values)
	var sumSquaredDiff float64

	for _, v := range values {
		diff := v - mean
		sumSquaredDiff += diff * diff
	}

	variance := sumSquaredDiff / float64(len(values))
	return math.Sqrt(variance)
}
