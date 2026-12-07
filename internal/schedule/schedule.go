// Package schedule implements day-of-week based activation specs: a
// comma-separated day list ("mon-sat", "1-6", "mon,wed,fri", 0/7 = Sunday)
package schedule

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// dayNames maps day names (case-insensitive) to their weekday numbers
var dayNames = map[string]int{
	"sun": 0, "sunday": 0,
	"mon": 1, "monday": 1,
	"tue": 2, "tuesday": 2,
	"wed": 3, "wednesday": 3,
	"thu": 4, "thursday": 4,
	"fri": 5, "friday": 5,
	"sat": 6, "saturday": 6,
}

// dayAbbrev renders weekday numbers back to names (index = time.Weekday)
var dayAbbrev = [...]string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}

// Schedule is a set of weekdays; the zero value does not exist - use a nil
// *Schedule to mean "every day"
type Schedule struct {
	days [7]bool
	spec string
}

// Parse parses a day-of-week spec: a comma-separated day list with ranges
// ("mon-sat", "1-6", "mon,wed,fri", "*", optional "/step" on a range). Day
// numbers: 0 and 7 are Sunday, 1 is Monday ... 6 is Saturday. An empty spec
// returns a nil Schedule (which means every day). Ranges wrap around
// (fri-mon covers Fri-Sun-Mon)
func Parse(spec string) (*Schedule, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, nil
	}
	s := &Schedule{spec: trimmed}
	if err := s.parseField(trimmed); err != nil {
		return nil, fmt.Errorf("schedule %q: %w", spec, err)
	}
	return s, nil
}

// Active reports whether t's weekday is in the schedule (a nil schedule is
// active every day)
func (s *Schedule) Active(t time.Time) bool {
	if s == nil {
		return true
	}
	return s.days[int(t.Weekday())]
}

// Spec returns the original spec text as configured
func (s *Schedule) Spec() string {
	if s == nil {
		return ""
	}
	return s.spec
}

// String renders the resolved day set ("mon,wed,fri"); "every day" when nil
func (s *Schedule) String() string {
	if s == nil {
		return "every day"
	}
	var names []string
	for i, on := range s.days {
		if on {
			names = append(names, dayAbbrev[i])
		}
	}
	if len(names) == 0 {
		return "every day"
	}
	return strings.Join(names, ",")
}

// parseField parses one comma-separated day-of-week spec
func (s *Schedule) parseField(field string) error {
	for _, part := range strings.Split(field, ",") {
		part = strings.TrimSpace(part)
		if part == "" || part == "*" {
			for i := range s.days {
				s.days[i] = true
			}
			continue
		}
		rangePart, stepPart, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(strings.TrimSpace(stepPart))
			if err != nil || n <= 0 {
				return fmt.Errorf("step %q: must be a positive integer", stepPart)
			}
			step = n
		}
		lo, hi, err := s.parseRange(strings.TrimSpace(rangePart))
		if err != nil {
			return err
		}
		if lo <= hi {
			for d := lo; d <= hi; d += step {
				s.days[d] = true
			}
		} else {
			// a wrapping range (fri-mon): lo..Sat then Sun..hi
			for d := lo; d <= 6; d += step {
				s.days[d] = true
			}
			for d := 0; d <= hi; d += step {
				s.days[d] = true
			}
		}
	}
	return nil
}

// parseRange parses one range endpoint pair ("mon", "5", "mon-sat", "1-6")
// into weekday numbers (0 = Sunday)
func (s *Schedule) parseRange(part string) (int, int, error) {
	if a, b, ok := strings.Cut(part, "-"); ok {
		lo, err := parseDay(strings.TrimSpace(a))
		if err != nil {
			return 0, 0, err
		}
		hi, err := parseDay(strings.TrimSpace(b))
		if err != nil {
			return 0, 0, err
		}
		return lo, hi, nil
	}
	d, err := parseDay(part)
	if err != nil {
		return 0, 0, err
	}
	return d, d, nil
}

// parseDay parses one day token: a name (sun..sunday) or a day number
// (0-7, 0 and 7 both mean Sunday)
func parseDay(token string) (int, error) {
	if n, ok := dayNames[strings.ToLower(token)]; ok {
		return n, nil
	}
	n, err := strconv.Atoi(token)
	if err != nil {
		return 0, fmt.Errorf("%q: not a day name (mon..sun) or a day number (0-7)", token)
	}
	if n < 0 || n > 7 {
		return 0, fmt.Errorf("%d: day number must be 0-7 (0 and 7 are Sunday)", n)
	}
	if n == 7 {
		n = 0
	}
	return n, nil
}
