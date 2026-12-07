package schedule

import (
	"testing"
	"time"
)

// mustParse parses or fails the test
func mustParse(t *testing.T, spec string) *Schedule {
	t.Helper()
	s, err := Parse(spec)
	if err != nil {
		t.Fatalf("Parse(%q): %v", spec, err)
	}
	return s
}

// on constructs a time falling on the given weekday
func on(wd time.Weekday) time.Time {
	// 2024-01-07 was a Sunday
	base := time.Date(2024, 1, 7, 12, 0, 0, 0, time.UTC)
	return base.AddDate(0, 0, int(wd))
}

// a nil (empty) schedule is active every day
func TestEmptyIsEveryDay(t *testing.T) {
	s := mustParse(t, "")
	if s != nil {
		t.Fatal("an empty spec must parse to a nil schedule")
	}
	var nilSched *Schedule
	for wd := time.Sunday; wd <= time.Saturday; wd++ {
		if !nilSched.Active(on(wd)) {
			t.Fatalf("a nil schedule must be active on %s", wd)
		}
	}
}

// the plain day list: names, numbers, ranges, lists
func TestDayList(t *testing.T) {
	cases := []struct {
		spec  string
		check func(*testing.T, *Schedule)
	}{
		{"mon-fri", func(t *testing.T, s *Schedule) {
			for _, wd := range []time.Weekday{time.Monday, time.Friday} {
				if !s.Active(on(wd)) {
					t.Fatalf("%q: %s must be active", "mon-fri", wd)
				}
			}
			for _, wd := range []time.Weekday{time.Saturday, time.Sunday} {
				if s.Active(on(wd)) {
					t.Fatalf("%q: %s must not be active", "mon-fri", wd)
				}
			}
		}},
		{"1-5", func(t *testing.T, s *Schedule) {
			for _, wd := range []time.Weekday{time.Monday, time.Friday} {
				if !s.Active(on(wd)) {
					t.Fatalf("%q: %s must be active", "1-5", wd)
				}
			}
		}},
		{"mon,wed,fri", func(t *testing.T, s *Schedule) {
			for _, wd := range []time.Weekday{time.Monday, time.Wednesday, time.Friday} {
				if !s.Active(on(wd)) {
					t.Fatalf("%q: %s must be active", "mon,wed,fri", wd)
				}
			}
			if s.Active(on(time.Tuesday)) {
				t.Fatalf("%q: tuesday must not be active", "mon,wed,fri")
			}
		}},
		{"0", func(t *testing.T, s *Schedule) {
			if !s.Active(on(time.Sunday)) {
				t.Fatalf("%q: sunday must be active", "0")
			}
		}},
		{"7", func(t *testing.T, s *Schedule) {
			if !s.Active(on(time.Sunday)) {
				t.Fatalf("%q: sunday (7) must be active", "7")
			}
		}},
		{"*", func(t *testing.T, s *Schedule) {
			for wd := time.Sunday; wd <= time.Saturday; wd++ {
				if !s.Active(on(wd)) {
					t.Fatalf("%q: %s must be active", "*", wd)
				}
			}
		}},
		{"fri-mon", func(t *testing.T, s *Schedule) {
			for _, wd := range []time.Weekday{time.Friday, time.Saturday, time.Sunday, time.Monday} {
				if !s.Active(on(wd)) {
					t.Fatalf("%q: %s must be active", "fri-mon", wd)
				}
			}
			if s.Active(on(time.Wednesday)) {
				t.Fatalf("%q: wednesday must not be active", "fri-mon")
			}
		}},
		{"MON-fri", func(t *testing.T, s *Schedule) {
			if !s.Active(on(time.Monday)) {
				t.Fatalf("%q: day names must be case-insensitive", "MON-fri")
			}
		}},
		{"mon-fri/2", func(t *testing.T, s *Schedule) {
			if !s.Active(on(time.Monday)) || !s.Active(on(time.Wednesday)) || !s.Active(on(time.Friday)) {
				t.Fatalf("%q: mon/wed/fri must be active", "mon-fri/2")
			}
			if s.Active(on(time.Tuesday)) {
				t.Fatalf("%q: tuesday must not be active", "mon-fri/2")
			}
		}},
	}
	for _, c := range cases {
		c.check(t, mustParse(t, c.spec))
	}
}

// invalid specs are rejected (a 5-field cron expression is not a valid spec)
func TestInvalid(t *testing.T) {
	for _, spec := range []string{"funday", "8", "1-9", "mon-", "mon/0", "-5", "0 9 * * mon-fri"} {
		if _, err := Parse(spec); err == nil {
			t.Fatalf("Parse(%q): must fail", spec)
		}
	}
}
