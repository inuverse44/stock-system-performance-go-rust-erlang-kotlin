package stock

import "testing"

func TestParseScheduleHeaderOnlyIsRejected(t *testing.T) {
	_, err := ParseSchedule("count\toffset_ns\n")
	if err == nil || err.Error() != "schedule has no groups" {
		t.Fatalf("got %v", err)
	}
}
