// Command open-url demonstrates a consumer-owned side effect on Discord events.
package main

import (
	"fmt"
	"os"
)

func main() {
	if err := runAct(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
