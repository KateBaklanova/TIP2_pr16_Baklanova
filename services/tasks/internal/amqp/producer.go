package amqp

import (
	"context"
	"encoding/json"
	"kate/services/jobs"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishTaskJob(ch *amqp.Channel, queueName, taskID string) error {
	job := jobs.TaskJob{
		Job:       "process_task",
		TaskID:    taskID,
		Attempt:   1,
		MessageID: uuid.New().String(),
	}
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return ch.PublishWithContext(
		context.Background(),
		"",
		queueName,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
}
