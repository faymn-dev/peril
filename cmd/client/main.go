package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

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

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilDirect, "pause."+username, routing.PauseKey, pubsub.QueueTransient, handlePause(gameState))
	if err != nil {
		log.Fatalf("Failed to declare and bind pause queue: %v.", err)
	}

	armyMovesQueueName := routing.ArmyMovesPrefix + "." + username
	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilTopic, armyMovesQueueName, routing.ArmyMovesPrefix+".*", pubsub.QueueTransient, handleMove(gameState, channel))
	if err != nil {
		log.Fatalf("Failed to declare and bind army_moves queue: %v.", err)
	}

	err = pubsub.SubscribeJSON(connection, routing.ExchangePerilTopic, routing.WarRecognitionsPrefix, routing.WarRecognitionsPrefix+".*", pubsub.QueueDurable, handleWar(gameState, channel))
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
			if len(words) < 2 {
				fmt.Printf("spam requires a number argument, like spam 10\n")
				continue
			}

			n, err := strconv.Atoi(words[1])
			if err != nil {
				fmt.Printf("spam requires a valid number argument, like spam 10\n")
				continue
			}

			for range n {
				pubsub.PublishGob(channel, routing.ExchangePerilTopic, routing.GameLogSlug+"."+gameState.GetUsername(), routing.GameLog{
					CurrentTime: time.Now(),
					Message:     gamelogic.GetMaliciousLog(),
					Username:    gameState.GetUsername(),
				})
			}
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

func handleMove(gs *gamelogic.GameState, channel *amqp.Channel) func(gamelogic.ArmyMove) pubsub.Acktype {
	return func(move gamelogic.ArmyMove) pubsub.Acktype {
		defer fmt.Print("> ")
		outcome := gs.HandleMove(move)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			err := pubsub.PublishJSON(channel, routing.ExchangePerilTopic, routing.WarRecognitionsPrefix+"."+gs.GetUsername(), gamelogic.RecognitionOfWar{
				Attacker: move.Player,
				Defender: gs.GetPlayerSnap(),
			})
			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		}

		return pubsub.NackDiscard
	}
}

func handleWar(gs *gamelogic.GameState, channel *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.Acktype {
	return func(w gamelogic.RecognitionOfWar) pubsub.Acktype {
		defer fmt.Print("> ")
		outcome, winner, loser := gs.HandleWar(w)
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon, gamelogic.WarOutcomeDraw:
			gameLog := routing.GameLog{
				CurrentTime: time.Now(),
				Message:     fmt.Sprintf("%s won a war against %s\n", winner, loser),
				Username:    gs.GetUsername(),
			}
			if outcome == gamelogic.WarOutcomeDraw {
				gameLog.Message = fmt.Sprintf("A war between %s and %s resulted in a draw\n", winner, loser)
			}

			err := pubsub.PublishGob(channel, routing.ExchangePerilTopic, routing.GameLogSlug+"."+w.Attacker.Username, gameLog)
			if err != nil {
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		}

		return pubsub.NackDiscard
	}
}

func handlePause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.Acktype {
	return func(playingState routing.PlayingState) pubsub.Acktype {
		defer fmt.Print("> ")
		gs.HandlePause(playingState)
		return pubsub.Ack
	}
}
