// Package snowflake converts Discord snowflake IDs to timestamps.
package snowflake

import (
	"fmt"
	"strconv"
	"time"
)

const discordEpochMs = 1420070400000

// Time returns the creation time encoded in a snowflake.
func Time(id string) (time.Time, error) {
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("snowflake: %q: %w", id, err)
	}
	ms := int64(n>>22) + discordEpochMs
	return time.UnixMilli(ms).UTC(), nil
}
