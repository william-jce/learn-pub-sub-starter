package main

import (
	"fmt"
	"log"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril server...")
	const connectionStr = "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionStr)
	if err != nil {
		log.Fatalf("connecting to RabbitMQ server: %v", err)
	}
	defer connection.Close()
	fmt.Println("Connection to RabbitMQ successful.")
	connChan, err := connection.Channel()
	if err != nil {
		log.Fatalf("creating connection channel: %v", err)
	}
	gamelogic.PrintServerHelp()
	gettingInput := true
	for gettingInput {
		inputs := gamelogic.GetInput()
		if len(inputs) == 0 {
			continue
		}
		switch inputs[0] {
		case "pause":
			fmt.Println("Sending 'pause' message")
			if err := pubsub.PublishJSON(connChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true}); err != nil {
				log.Fatalf("publshing pause to exchange: %v", err)
			}
		case "resume":
			fmt.Println("Sending 'resume' message")
			if err := pubsub.PublishJSON(connChan, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: false}); err != nil {
				log.Fatalf("publshing resume to exchange: %v", err)
			}
		case "quit":
			fmt.Println("Exiting")
			gettingInput = false
		default:
			fmt.Println("Command not recognised")
		}
	}
}
