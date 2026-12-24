// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>
package main

import (
	"fmt"
	"os"
	"strconv"

	vazi "github.com/Ibrahim35pe/VAZI-DB/sdk/go/v3"
)

func main() {
	port, _ := strconv.Atoi(os.Getenv("VAZI_PORT"))
	if port == 0 {
		port = 7654
	}
	client, err := vazi.Connect(vazi.ConnectOptions{
		Port: port, Username: "admin", Password: os.Getenv("VAZI_PASSWORD"),
	})
	if err != nil {
		panic(err)
	}
	defer client.Close()
	fmt.Printf("connected database=%s revision=%v role=%s\n", client.Database, client.PinnedRevision, client.Role)
	if _, err := client.Query("CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))"); err != nil {
		panic(err)
	}
	err = client.Transaction(vazi.IsolationDefault, func(tx *vazi.Client) error {
		_, err := tx.Query("INSERT INTO users VALUES (?, ?, ?)", int64(1), "Ibrahim", vazi.MoneyOf(1050, "USD"))
		return err
	})
	if err != nil {
		panic(err)
	}
	res, err := client.Query("SELECT id, name, balance FROM users ORDER BY id")
	if err != nil {
		panic(err)
	}
	for _, row := range res.Rows {
		fmt.Println(row)
	}
	if err := client.Ping(); err != nil {
		panic(err)
	}
}
