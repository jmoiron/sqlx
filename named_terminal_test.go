package sqlx

import "testing"

func TestNamedRetainsTerminalUnderscore(t *testing.T) {
	args := map[string]interface{}{"id_": 42, "_": 43}
	for _, test := range []struct {
		statement string
		want      string
		arg       int
	}{
		{"UPDATE t_user SET active = 1 WHERE id_ = :id_", "UPDATE t_user SET active = 1 WHERE id_ = ?", 42},
		{"SELECT :id_ ", "SELECT ? ", 42},
		{"SELECT :_", "SELECT ?", 43},
		{"SELECT :id_;", "SELECT ?;", 42},
	} {
		t.Run(test.statement, func(t *testing.T) {
			query, values, err := Named(test.statement, args)
			if err != nil {
				t.Fatal(err)
			}
			if query != test.want || len(values) != 1 || values[0] != test.arg {
				t.Fatalf("got query %q, args %v; want %q, [%d]", query, values, test.want, test.arg)
			}
		})
	}
}
