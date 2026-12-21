package sqlite

import (
	"testing"
	"time"

	"github.com/hydronica/trial"
	"github.com/pcelvng/task"
)

func TestAlertReportDate(t *testing.T) {
	fn := func(alerts []AlertRecord) (string, error) {
		return AlertReportDate(alerts), nil
	}
	day19 := time.Date(2026, 12, 19, 4, 52, 9, 0, time.UTC)
	day20 := time.Date(2026, 12, 20, 0, 5, 0, 0, time.UTC)
	cases := trial.Cases[[]AlertRecord, string]{
		"midnight batch uses earliest alert day": {
			Input: []AlertRecord{
				{CreatedAt: day19},
				{CreatedAt: day20},
			},
			Expected: "2026-12-19",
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
	want := utcCalendarDate(time.Now())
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
