package main

import (
	"Kafka-task/internal/app/producer"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	// Создаём приложение (читает .env внутри)
	app, err := producer.NewApp()
	if err != nil {
		log.Fatalf("failed to create producer app: %v", err)
	}
	defer app.Close()

	// Канал для сигналов
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// Запускаем (отправляет батч)
	go func() {
		if err := app.Run(); err != nil {
			app.LogError("producer run failed", err)
		}
	}()

	// Ждём сигнала остановки
	<-sigChan
	app.LogInfo("shutting down producer")
}
