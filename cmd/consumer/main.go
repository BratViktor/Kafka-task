package main

import (
	"Kafka-task/internal/app/consumer"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	app, err := consumer.NewApp()
	if err != nil {
		log.Fatalf("failed to create consumer app: %v", err)
	}
	defer app.Close()

	// Запускаем consumer в горутине (блокирующий цикл)
	go func() {
		if err := app.Run(); err != nil {
			app.LogError("consumer run error", err)
		}
	}()

	// Ожидание сигнала
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	app.Shutdown()
}
