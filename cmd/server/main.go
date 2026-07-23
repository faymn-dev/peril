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

	pauseChannel, err := connection.Channel()
	if err != nil {
		log.Fatal("Failed to initialize AMQP channel.")
	}

	err = pubsub.SubscribeGob(connection, routing.ExchangePerilTopic, routing.GameLogSlug, routing.GameLogSlug+".*", pubsub.QueueDurable, handleLogs())
	if err != nil {
		log.Fatalf("Failed to subscribe to %s queue: %v.", routing.GameLogSlug, err)
	}

	gamelogic.PrintServerHelp()

outer:
	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}

		switch words[0] {
		case "pause":
			err = pubsub.PublishJSON(pauseChannel, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: true,
			})
			if err != nil {
				log.Printf("Failed to publish JSON: %v", err)
			}
		case "resume":
			err = pubsub.PublishJSON(pauseChannel, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{
				IsPaused: false,
			})
			if err != nil {
				log.Printf("Failed to publish JSON: %v", err)
			}
		case "quit":
			gamelogic.PrintQuit()
			break outer
		case "help":
			gamelogic.PrintServerHelp()
		default:
			log.Printf("Invalid command %q.", words[0])
		}
	}

	<-ctx.Done()
	log.Println("Closing connection.")
}

func handleLogs() func(routing.GameLog) pubsub.Acktype {
	return func(gameLog routing.GameLog) pubsub.Acktype {
		defer fmt.Println("> ")
		err := gamelogic.WriteLog(gameLog)
		if err != nil {
			return pubsub.NackDiscard
		}
		return pubsub.Ack
	}
}
