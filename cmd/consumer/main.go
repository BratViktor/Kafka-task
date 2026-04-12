package main

import (
	"log"

	"Kafka-task/internal/app/consumer"
)

func main() {
	app := kafka.ConsumerApp{}
	if err := app.Run(); err != nil {
		log.Fatalf("consumer failed: %v", err)
	}
}
