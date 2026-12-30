package main

import (
	"log"
	"net/http"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
)

func main() {
	server := &http.Server{
		Addr:              "127.0.0.1:8080",
		Handler:           coordinator.NewHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("Starting coordinator on %s", server.Addr)
	log.Fatal(server.ListenAndServe())
}
