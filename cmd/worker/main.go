package main

import (
	"flag"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"strconv"
	"time"
)

func main() {
	port := flag.Int("port", 0, "Port to listen on (required)")
	flag.Parse()

	if *port <= 0 {
		log.Fatal("--port is required and must be > 0")
	}

	mux := http.NewServeMux()

	// /health — просто 200 OK
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})

	// /work — имитация нагрузки: считаем большое число Фибоначчи
	mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
		n := 10000 // фиксированное большое число для нагрузки
		if v := r.URL.Query().Get("n"); v != "" {
			if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 && parsed < 50000 {
				n = parsed
			}
		}

		start := time.Now()
		result := fibBig(n)
		elapsed := time.Since(start)

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"n":%d,"digits":%d,"elapsed_ms":%d}`, n, len(result.String()), elapsed.Milliseconds())
	})

	addr := ":" + strconv.Itoa(*port)
	log.Printf("Worker starting on %s", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

// fibBig вычисляет n-е число Фибоначчи через math/big (для нагрузки на CPU)
func fibBig(n int) *big.Int {
	a := big.NewInt(0)
	b := big.NewInt(1)
	for i := 0; i < n; i++ {
		a.Add(a, b)
		a, b = b, a
	}
	return a
}
