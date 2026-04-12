package main

import (
	"log"

	"Kafka-task/internal/app/producer"
)

func main() {
	app := producer.ProducerApp{}
	if err := app.Run(); err != nil {
		log.Fatalf("producer failed: %v", err)
	}
}
