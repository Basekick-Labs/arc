package main

import (
	"fmt"

	"github.com/basekick-labs/arc/internal/config"
)

func main() {
	for _, key := range config.DefaultConfigKeys() {
		fmt.Println(key)
	}
}
