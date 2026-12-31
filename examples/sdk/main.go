// Run with go run ./examples/sdk [coordinator-url].
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/client"
)

func main() {
	base := "http://127.0.0.1:8080"
	if len(os.Args) > 1 {
		base = os.Args[1]
	}
	c, err := client.New(base, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	id, err := c.Submit(ctx, client.Definition{ID: "sdk-demo", Tasks: []client.TaskDefinition{
		{ID: "prepare", Type: "noop"},
		{ID: "finish", Type: "work", DurationMS: 250, DependsOn: []string{"prepare"}},
	}})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("Submitted", id)
	run, err := c.Wait(ctx, id, 200*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}
	if run.Status != client.Succeeded {
		log.Fatalf("%s: %s", run.Status, run.ErrorMessage)
	}
	fmt.Println(run.Status, len(run.Tasks), "tasks")
}
