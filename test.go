package main

import (
	"github.com/joho/godotenv"
	"log"
)

func main() {
	log.Println("Starting...")
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file:", err)
	}
	log.Println("OK")
}
