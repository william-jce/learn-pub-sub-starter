package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	data, err := json.Marshal(val)
	if err != nil {
		return err
	}

	return ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        data,
	})
}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	connChan, queue, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}
	fmt.Printf("Queue %v declared\n", queue.Name)
	results, err := connChan.Consume(queue.Name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	go func() {
		for msg := range results {
			var result T
			if err := json.Unmarshal(msg.Body, &result); err != nil {
				fmt.Printf("unmarshalling message %v\n", err)
				continue
			}
			handler(result)
			if err := msg.Ack(false); err != nil {
				fmt.Printf("acknowledging message %v\n", err)
			}
		}
	}()

	return nil
}
