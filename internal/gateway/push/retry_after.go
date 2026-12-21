package push

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/metadata"
)

// gRPC может вернуть Retry-After как в заголовках, так и в трейлерах ошибки.
func retryAfter(sources ...metadata.MD) (time.Duration, bool) {
	for _, src := range sources {
		for _, value := range src.Get("retry-after") {
			value = strings.TrimSpace(value)
			if seconds, err := strconv.ParseUint(value, 10, 63); err == nil {
				if seconds > math.MaxInt64/uint64(time.Second) {
					return time.Duration(math.MaxInt64), true
				}
				return time.Duration(seconds) * time.Second, true
			}
			if date, err := http.ParseTime(value); err == nil {
				return max(0, time.Until(date)), true
			}
		}
	}
	return 0, false
}
