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

	username := os.Getenv("PERIL_USERNAME")
	if len(username) == 0 {
		username, err = gamelogic.ClientWelcome()
		if err != nil {
			log.Fatal("Failed to get username.")
		}
	}

	_, _, err = pubsub.DeclareAndBind(connection, routing.ExchangePerilDirect, "pause."+username, routing.PauseKey, pubsub.QueueTransient)
	if err != nil {
		log.Fatalf("Failed to declare and bind queue: %v.", err)
	}

	<-ctx.Done()
	log.Println("Closing connection.")
}
