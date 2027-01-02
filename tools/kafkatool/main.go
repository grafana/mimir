// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"os"

	"github.com/alecthomas/kingpin/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func main() {
	var (
		kafkaAddress      string
		kafkaClientID     string
		kafkaClient       *kgo.Client
		kafkaSASLUsername string
		kafkaSASLPassword string
	)

	var compartments compartmentFlags

	app := kingpin.New("kafkatool", "A command-line tool to manage Kafka.")
	app.Flag("kafka-address", "Kafka broker address.").Required().StringVar(&kafkaAddress)
	app.Flag("kafka-client-id", "Kafka client ID.").StringVar(&kafkaClientID)
	app.Flag("kafka-sasl-username", "SASL username. SASL plain authentication is enabled when both username and password are set.").StringVar(&kafkaSASLUsername)
	app.Flag("kafka-sasl-password", "SASL password. SASL plain authentication is enabled when both username and password are set.").StringVar(&kafkaSASLPassword)

	compartments.register(app)

	// Create the Kafka client before any command is executed.
	app.Action(func(_ *kingpin.ParseContext) error {
		var err error
		var auth sasl.Mechanism

		// Resolve the Kafka cluster of the write compartment, if any.
		kafkaAddress, kafkaSASLUsername, kafkaSASLPassword, err = compartments.kafkaConnection(kafkaAddress, kafkaSASLUsername, kafkaSASLPassword)
		if err != nil {
			return err
		}

		if kafkaSASLUsername != "" && kafkaSASLPassword != "" {
			auth = plain.Plain(func(_ context.Context) (plain.Auth, error) {
				return plain.Auth{
					User: kafkaSASLUsername,
					Pass: kafkaSASLPassword,
				}, nil
			})
		}

		kafkaClient, err = CreateKafkaClient(kafkaAddress, kafkaClientID, auth)
		return err
	})

	// Ensure to close the Kafka client before exiting.
	defer func() {
		if kafkaClient != nil {
			kafkaClient.Close()
		}
	}()

	printer := &StdoutPrinter{}

	// Function passed to commands to resolve the topic of the read compartment.
	topicResolver := topicResolver{resolver: compartments.resolveTopic}

	// Function passed to commands to get Kafka client.
	getKafkaClient := func() *kgo.Client {
		return kafkaClient
	}

	createPartitionsCommand := &CreatePartitionsCommand{}
	createPartitionsCommand.topicResolver = topicResolver
	createPartitionsCommand.Register(app, getKafkaClient, printer)

	createTopicCommand := &CreateTopicCommand{}
	createTopicCommand.topicResolver = topicResolver
	createTopicCommand.Register(app, getKafkaClient, printer)

	listTopicsCommand := &ListTopicsCommand{}
	listTopicsCommand.Register(app, getKafkaClient, printer)

	consumerGroupCommand := &ConsumerGroupCommand{}
	consumerGroupCommand.topicResolver = topicResolver
	consumerGroupCommand.Register(app, getKafkaClient, printer)

	clusterMetadataCommand := &BrokersCommand{}
	clusterMetadataCommand.topicResolver = topicResolver
	clusterMetadataCommand.Register(app, getKafkaClient, printer)

	dumpCommand := &DumpCommand{}
	dumpCommand.topicResolver = topicResolver
	dumpCommand.Register(app, getKafkaClient, printer)

	offsetsCommand := &OffsetsCommand{}
	offsetsCommand.topicResolver = topicResolver
	offsetsCommand.Register(app, getKafkaClient, printer)

	kingpin.MustParse(app.Parse(os.Args[1:]))
}
