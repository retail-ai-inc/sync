package domain

import (
	"encoding/json"
	"fmt"
	"strings"
)

// DailyField reports the date column a table's count query names, or "" when it
// names none.
//
// A condition besides the date is refused rather than dropped: the counts would
// then be of something other than what was asked for, and would still look like
// an answer.
func DailyField(table string, countQuery map[string]interface{}) (string, error) {
	if len(countQuery) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(countQuery)
	if err != nil {
		return "", fmt.Errorf("read the count query of %s: %w", table, err)
	}
	var query CountQuery
	if err := json.Unmarshal(raw, &query); err != nil {
		return "", fmt.Errorf("read the count query of %s: %w", table, err)
	}

	field, others := "", 0
	for _, condition := range query.Conditions {
		if condition.Table != "" && !strings.EqualFold(condition.Table, table) {
			continue
		}
		if condition.Operator == "dateRange" && condition.Field != "" && field == "" {
			field = condition.Field
			continue
		}
		others++
	}
	if field != "" && others > 0 {
		return "", fmt.Errorf("the count query of %s has conditions besides its date, and a "+
			"daily count takes the date alone", table)
	}
	return field, nil
}
