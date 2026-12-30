# types

The types package provides some useful types which implement the `sql.Scanner`
and `driver.Valuer` interfaces, suitable for use as scan and value targets with
database/sql.

## Inserting and reading JSON with PostgreSQL

Given a table `events (payload json NOT NULL)`, use `RETURNING` to read the
inserted JSON in the same query. This example uses `database/sql` and
`github.com/jmoiron/sqlx/types`.

```go
func insertEvent(db *sql.DB) (string, error) {
	payload := types.JSONText(`{"kind":"signup"}`)
	var stored types.JSONText
	err := db.QueryRow(
		"INSERT INTO events (payload) VALUES ($1) RETURNING payload",
		payload,
	).Scan(&stored)
	if err != nil {
		return "", err
	}

	var event struct{ Kind string }
	if err := stored.Unmarshal(&event); err != nil {
		return "", err
	}
	return event.Kind, nil
}
```

Pass the value as a query argument and a pointer as the scan destination.
`JSONText.Value` validates the JSON before sending it to the driver.
`Scan` copies the returned data without validating it, so check the error
from `Unmarshal` when decoding it. For a nullable column, scan into
`types.NullJSONText` and check `Valid` before decoding.
