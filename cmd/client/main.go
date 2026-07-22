package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/faymn-dev/learn-pubsub/internal/gamelogic"
	"github.com/faymn-dev/learn-pubsub/internal/pubsub"
	"github.com/faymn-dev/learn-pubsub/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	connection, err := amqp.Dial(os.Getenv("AMQP_URL"))
	if err != nil {
		log.Fatal("Failed to initialize AMQP connection.")
	}
	defer connection.Close()
	log.Println("Connected.")

	username := os.Getenv("PERIL_USERNAME")
	if len(username) == 0 {
		username, err = gamelogic.ClientWelcome()
		if err != nil {
			log.Fatal("Failed to get username.")
		}
	}

	gameState := gamelogic.NewGameState(username)

	channel, err := connection.Channel()
	if err != nil {
		log.Fatal("Failed to initialize AMQP channel.")
	}

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilDirect, "pause."+username, routing.PauseKey, pubsub.QueueTransient, handlerPause(gameState))
	if err != nil {
		log.Fatalf("Failed to declare and bind pause queue: %v.", err)
	}

	armyMovesQueueName := routing.ArmyMovesPrefix + "." + username
	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilTopic, armyMovesQueueName, routing.ArmyMovesPrefix+".*", pubsub.QueueTransient, handlerMove(gameState))
	if err != nil {
		log.Fatalf("Failed to declare and bind army_moves queue: %v.", err)
	}

outer:
	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}

		switch words[0] {
		case "spawn":
			gameState.CommandSpawn(words)
		case "move":
			move, err := gameState.CommandMove(words)
			if err != nil {
				fmt.Printf("Failed to use the move command: %v\n", err)
			}

			err = pubsub.PublishJSON(channel, routing.ExchangePerilTopic, armyMovesQueueName, move)
			if err != nil {
				fmt.Printf("Failed to publish move data: %v", err)
			}
		case "status":
			gameState.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			fmt.Println("Spamming not allowed yet!")
		case "quit":
			gamelogic.PrintQuit()
			break outer
		default:
			log.Printf("Invalid command %q.", words[0])
		}
	}

	<-ctx.Done()
	log.Println("Closing connection.")
}

func handlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) pubsub.Acktype {
	return func(armyMove gamelogic.ArmyMove) pubsub.Acktype {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(armyMove)
		if outcome == gamelogic.MoveOutComeSafe || outcome == gamelogic.MoveOutcomeMakeWar {
			return pubsub.Ack
		}
		return pubsub.NackDiscard
	}
}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.Acktype {
	return func(playingState routing.PlayingState) pubsub.Acktype {
		defer fmt.Print("> ")
		gs.HandlePause(playingState)
		return pubsub.Ack
	}
}
