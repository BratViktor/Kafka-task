package domain

import "time"

type Message struct {
	ID        string    `json:"id"`
	Payload   string    `json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

func NewMessage(id, payload string) Message {
	return Message{
		ID:        id,
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	}
}
