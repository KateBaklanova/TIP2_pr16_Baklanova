package rabbit

import (
	amqp "github.com/rabbitmq/amqp091-go"
)

func DeclareQueues(ch *amqp.Channel) error {
	// DLX
	err := ch.ExchangeDeclare(
		"task_jobs_dlx", // имя exchange
		"direct",        // тип
		true,            // durable
		false,           // auto-delete
		false,           // internal
		false,           // no-wait
		nil,             // args
	)
	if err != nil {
		return err
	}

	// DLQ
	_, err = ch.QueueDeclare(
		"task_jobs_dlq",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	// DLQ к DLX
	err = ch.QueueBind(
		"task_jobs_dlq",
		"task_jobs_dlq",
		"task_jobs_dlx",
		false,
		nil,
	)
	if err != nil {
		return err
	}

	// с DLX
	args := amqp.Table{
		"x-dead-letter-exchange":    "task_jobs_dlx",
		"x-dead-letter-routing-key": "task_jobs_dlq",
	}
	_, err = ch.QueueDeclare(
		"task_jobs",
		true,
		false,
		false,
		false,
		args,
	)
	return err
}
