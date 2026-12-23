package domain

import "testing"

func conditions(list ...map[string]interface{}) map[string]interface{} {
	all := make([]interface{}, len(list))
	for i, c := range list {
		all[i] = c
	}
	return map[string]interface{}{"conditions": all}
}

func TestTheDateColumnComesFromTheTablesOwnCondition(t *testing.T) {
	date := map[string]interface{}{"table": "orders", "field": "BookedOn", "operator": "dateRange", "value": "daily"}
	other := map[string]interface{}{"table": "other", "field": "x", "operator": "=", "value": "1"}

	if got, err := DailyField("orders", conditions(date, other)); err != nil || got != "BookedOn" {
		t.Errorf("DailyField = %q, %v, want BookedOn", got, err)
	}
	if got, err := DailyField("orders", nil); err != nil || got != "" {
		t.Errorf("DailyField = %q, %v, want none for a table with no query", got, err)
	}

	narrower := map[string]interface{}{"table": "orders", "field": "kind", "operator": "=", "value": "a"}
	if _, err := DailyField("orders", conditions(date, narrower)); err == nil {
		t.Error("a second condition was accepted, and would have been left out of the count")
	}
}
