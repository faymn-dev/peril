package main

import (
	"context"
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

	channel, err := connection.Channel()
	if err != nil {
		log.Fatal("Failed to initialize AMQP channel.")
	}

	gamelogic.PrintServerHelp()

outer:
	for {
		input := gamelogic.GetInput()
		switch input[0] {
		case "pause":
			err = pubsub.PublishJSON(channel, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: true,
			})
			if err != nil {
				log.Printf("Failed to publish JSON: %v", err)
			}
		case "resume":
			err = pubsub.PublishJSON(channel, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: false,
			})
			if err != nil {
				log.Printf("Failed to publish JSON: %v", err)
			}
		case "quit":
			gamelogic.PrintQuit()
			break outer
		default:
			log.Printf("Invalid command %q.", input[0])
		}
	}

	<-ctx.Done()
	log.Println("Closing connection.")
}
