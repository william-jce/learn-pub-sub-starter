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
	fmt.Println("Starting Peril client...")
	const connectionStr = "amqp://guest:guest@localhost:5672/"
	connection, err := amqp.Dial(connectionStr)
	if err != nil {
		log.Fatalf("connecting to RabbitMQ server: %v", err)
	}
	defer connection.Close()
	fmt.Println("Connection to RabbitMQ successful.")

	userName, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatalf("signing in: %v", err)
	}

	queueName := routing.PauseKey + "." + userName
	_, _, err = pubsub.DeclareAndBind(connection, routing.ExchangePerilDirect, queueName, routing.PauseKey, pubsub.Transient)
	if err != nil {
		log.Fatalf("establishing connection and queue: %v", err)
	}

	newGameState := gamelogic.NewGameState(userName)
	for {
		inputs := gamelogic.GetInput()
		if len(inputs) == 0 {
			continue
		}
		switch inputs[0] {
		case "spawn":
			if err := newGameState.CommandSpawn(inputs); err != nil {
				fmt.Printf("spawning %v\n", err)
			}
		case "move":
			_, err := newGameState.CommandMove(inputs)
			if err != nil {
				fmt.Printf("moving %v\n", err)
			} else {
				fmt.Println("Move successful")
			}
		case "status":
			newGameState.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			fmt.Println("Spamming not allowed yet!")
		case "quit":
			fmt.Println("Exiting")
			gamelogic.PrintQuit()
		default:
			fmt.Println("Command not recognised")
		}
	}
}
