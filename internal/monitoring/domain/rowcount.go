package domain

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/retail-ai-inc/sync/internal/platform/timex"
)

type CountQuery struct {
	Conditions []CountCondition `json:"conditions"`
}

type CountCondition struct {
	Field    string `json:"field"`
	Operator string `json:"operator"`
	Table    string `json:"table"`
	Value    string `json:"value"`
}

// String is the condition as the log may show it.
func (c CountCondition) String() string {
	value := Shown(c.Value)
	if c.Operator == "dateRange" {
		switch strings.ToLower(c.Value) {
		case "daily", "today", "yesterday", "weekly", "monthly":
			value = c.Value
		}
	}
	return fmt.Sprintf("%s %s %q", c.Field, c.Operator, value)
}

// Shown is what the log may show of a value that somebody counts by: a number or
// a date, and of any other text, such as an e-mail address, only that there is one.
func Shown(value string) string {
	if _, err := strconv.ParseFloat(value, 64); err == nil || value == "" || timex.IsDate(value) {
		return value
	}
	return "***"
}

func ParseInt(s string) (int, error) {
	return strconv.Atoi(s)
}
