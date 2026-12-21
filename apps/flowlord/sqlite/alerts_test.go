package sqlite

import (
	"strings"
	"testing"
	"time"

	"github.com/hydronica/trial"
	"github.com/pcelvng/task"
)

func TestAlertReportDates(t *testing.T) {
	fn := func(alerts []AlertRecord) (string, error) {
		return strings.Join(AlertReportDates(alerts), ","), nil
	}
	day19Late := time.Date(2026, 12, 19, 23, 0, 0, 0, time.UTC)
	day20Early := time.Date(2026, 12, 20, 2, 0, 0, 0, time.UTC)
	day19 := time.Date(2026, 12, 19, 4, 52, 9, 0, time.UTC)
	cases := trial.Cases[[]AlertRecord, string]{
		"deferred summary spanning utc midnights lists both days": {
			Input: []AlertRecord{
				{CreatedAt: day19Late},
				{CreatedAt: day20Early},
			},
			Expected: "2026-12-19,2026-12-20",
		},
		"single alert uses its utc day": {
			Input:    []AlertRecord{{CreatedAt: day19}},
			Expected: "2026-12-19",
		},
	}
	trial.New(fn, cases).SubTest(t)
}

func TestAddAlertUpdatesDateIndex(t *testing.T) {
	db := &SQLite{LocalPath: ":memory:"}
	if err := db.initDB(); err != nil {
		t.Fatalf("initDB: %v", err)
	}
	defer db.Close()

	if err := db.AddAlert(task.Task{ID: "a1", Type: "taskman"}, "err"); err != nil {
		t.Fatalf("AddAlert: %v", err)
	}

	dates, err := db.DatesByType("alerts")
	if err != nil {
		t.Fatalf("DatesByType: %v", err)
	}
	want := time.Now().UTC().Format("2006-01-02")
	if len(dates) != 1 || dates[0] != want {
		t.Fatalf("date_index alerts = %v, want [%s]", dates, want)
	}

	_, total, err := db.GetAlertsByDate(time.Now(), 1, 10)
	if err != nil {
		t.Fatalf("GetAlertsByDate: %v", err)
	}
	if total != 1 {
		t.Fatalf("GetAlertsByDate total = %d, want 1", total)
	}
}
