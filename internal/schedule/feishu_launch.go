package schedule

import (
	"context"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const feishuLaunchPrefix = "launch-schedule-feishu-"

// NewFeishuLaunchID scopes the Hub-minted actor credential to one launch and
// lets the Hub recover the frozen origin from the schedule's creator record.
func NewFeishuLaunchID(scheduleID int64) string {
	return feishuLaunchPrefix + strconv.FormatInt(scheduleID, 10) + "-" + uuid.NewString()
}

func FeishuLaunchScheduleID(launchID string) int64 {
	encoded, ok := strings.CutPrefix(launchID, feishuLaunchPrefix)
	if !ok {
		return 0
	}
	id, nonce, _ := strings.Cut(encoded, "-")
	scheduleID, err := strconv.ParseInt(id, 10, 64)
	if err != nil || scheduleID <= 0 || uuid.Validate(nonce) != nil {
		return 0
	}
	return scheduleID
}

func SubtaskScheduleID(ctx context.Context) int64 {
	run, _ := ctx.Value(executionKey{}).(*Execution)
	if run == nil {
		return 0
	}
	return run.ScheduleID
}
