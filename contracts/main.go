package main

import (
	"encoding/json"
	"fmt"
	"os"
)

type OldEvent struct {
	EventID       string `json:"event_id"`
	OrderID       string `json:"order_id"`
	Status        string `json:"status"`
	SchemaVersion int    `json:"schema_version"`
}

type NewEvent struct {
	OldEvent
	Source string `json:"source"`
}

func main() {
	if len(os.Args) != 3 || (os.Args[1] != "old" && os.Args[1] != "new") {
		panic("old|new file.json")
	}
	payload, err := os.ReadFile(os.Args[2])
	if err != nil {
		panic(err)
	}
	var event OldEvent
	var source string
	if os.Args[1] == "old" {
		// У старого типа нет source, Unmarshal допускает неизвестные поля
		if err := json.Unmarshal(payload, &event); err != nil {
			panic(err)
		}
	} else {
		var updated NewEvent
		if err := json.Unmarshal(payload, &updated); err != nil {
			panic(err)
		}
		event, source = updated.OldEvent, updated.Source
		if source == "" {
			source = "unknown"
		}
	}
	// Декодирование не заменяет проверки обязательности и допустимых значений
	if event.EventID == "" || event.OrderID == "" || event.Status == "" {
		panic("required field missing")
	}
	if event.SchemaVersion < 1 || event.SchemaVersion > 2 {
		panic("unsupported schema_version")
	}
	if event.Status != "created" && event.Status != "paid" {
		panic("unknown status")
	}
	if os.Args[1] == "new" {
		fmt.Printf("accepted %s %s source=%s\n", event.EventID, event.Status, source)
	} else {
		fmt.Printf("accepted %s %s\n", event.EventID, event.Status)
	}
}
