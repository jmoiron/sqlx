package sqlx_test

import (
	"fmt"
	"log"

	_ "github.com/mattn/go-sqlite3"

	"github.com/jmoiron/sqlx"
)

// When joined tables share column names, alias each column as "prefix.column".
// The prefix matches the db tag of a nested struct, and the rest matches the
// db tag of a field inside it.
func ExampleDB_Select_join() {
	type Team struct {
		ID   int    `db:"id"`
		Name string `db:"name"`
	}
	type Game struct {
		ID   int  `db:"id"`
		Home Team `db:"home"`
		Away Team `db:"away"`
	}

	db, err := sqlx.Connect("sqlite3", ":memory:")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	db.MustExec(`
		CREATE TABLE team (id INTEGER PRIMARY KEY, name TEXT);
		CREATE TABLE game (id INTEGER PRIMARY KEY, home_id INTEGER, away_id INTEGER);
		INSERT INTO team (id, name) VALUES (1, 'Pittsburgh Pirates'), (2, 'Baltimore Orioles');
		INSERT INTO game (id, home_id, away_id) VALUES (10, 1, 2);`)

	var games []Game
	err = db.Select(&games, `
		SELECT game.id,
			home.id AS "home.id", home.name AS "home.name",
			away.id AS "away.id", away.name AS "away.name"
		FROM game
		JOIN team AS home ON home.id = game.home_id
		JOIN team AS away ON away.id = game.away_id`)
	if err != nil {
		log.Fatal(err)
	}

	for _, g := range games {
		fmt.Printf("game %d: %s (%d) vs %s (%d)\n", g.ID, g.Home.Name, g.Home.ID, g.Away.Name, g.Away.ID)
	}
	// Output: game 10: Pittsburgh Pirates (1) vs Baltimore Orioles (2)
}
