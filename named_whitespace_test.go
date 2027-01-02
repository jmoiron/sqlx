package sqlx

import (
	"reflect"
	"testing"
)

func TestNamedPreservesColonBeforeWhitespace(t *testing.T) {
	tests := []struct {
		query string
		want  string
		args  []interface{}
	}{
		{"SELECT '1: profiles' AS p FROM profiles", "SELECT '1: profiles' AS p FROM profiles", nil},
		{"SELECT :value -- TODO: comment\n", "SELECT ? -- TODO: comment\n", []interface{}{7}},
		{"SELECT ':\ttext', :value", "SELECT ':\ttext', ?", []interface{}{7}},
		{"SELECT 1 -- note: ", "SELECT 1 -- note: ", nil},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			got, args, err := Named(tt.query, map[string]interface{}{"value": 7})
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("query = %q, want %q", got, tt.want)
			}
			if len(args) != len(tt.args) || (len(args) > 0 && !reflect.DeepEqual(args, tt.args)) {
				t.Errorf("args = %v, want %v", args, tt.args)
			}
		})
	}
}
