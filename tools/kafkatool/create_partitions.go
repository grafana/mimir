// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/alecthomas/kingpin/v2"
	"github.com/pkg/errors"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// CreatePartitionsCommand creates Kafka partitions.
type CreatePartitionsCommand struct {
	topicResolver

	getKafkaClient func() *kgo.Client
	printer        Printer

	topic         string
	numPartitions int
}

// Register is used to register the command to a parent command.
func (c *CreatePartitionsCommand) Register(app *kingpin.Application, getKafkaClient func() *kgo.Client, printer Printer) {
	c.getKafkaClient = getKafkaClient
	c.printer = printer

	cmd := app.Command("create-partitions", "Creates Kafka partitions to a topic.").Action(c.createPartitions)
	cmd.Flag("topic", "Kafka topic to which partitions should be added.").Required().StringVar(&c.topic)
	cmd.Flag("num-partitions", "Number of additional partitions to add to the topic.").Required().IntVar(&c.numPartitions)
}

func (c *CreatePartitionsCommand) createPartitions(_ *kingpin.ParseContext) error {
	if err := c.resolveTopic(&c.topic); err != nil {
		return err
	}

	client := c.getKafkaClient()
	adm := kadm.NewClient(client)

	// Get the current number of partitions (just for logging purposes).
	details, err := getTopicDetails(adm, c.topic)
	if err != nil {
		return err
	}

	c.printer.PrintLine(fmt.Sprintf("Number of partitions before creating additional partitions: %d", len(details.Partitions)))

	// getTopicDetails serves metadata from the kgo client cache (up to MetadataMinAge).
	// Purge it so the post-create read below reflects the new partition count rather than the value just cached above.
	client.PurgeTopicsFromClient(c.topic)

	// Create new partitions.
	responses, err := adm.CreatePartitions(context.Background(), c.numPartitions, c.topic)
	if err != nil {
		return err
	}

	res, err := responses.On(c.topic, nil)
	if err != nil {
		return err
	}

	if res.Err != nil {
		return res.Err
	}

	c.printer.PrintLine(fmt.Sprintf("Created %d additional partitions to topic %s", c.numPartitions, c.topic))

	// Get the current number of partitions (just for logging purposes).
	details, err = getTopicDetails(adm, c.topic)
	if err != nil {
		return err
	}

	c.printer.PrintLine(fmt.Sprintf("Number of partitions after creating additional partitions: %d", len(details.Partitions)))
	return nil
}

var errTopicNotFound = errors.New("topic not found")

func getTopicDetails(adm *kadm.Client, topic string) (kadm.TopicDetail, error) {
	topics, err := adm.ListTopics(context.Background(), topic)
	if err != nil {
		return kadm.TopicDetail{}, errors.Wrap(err, "failed to list topics")
	}

	details, ok := topics[topic]
	if !ok || stderrors.Is(details.Err, kerr.UnknownTopicOrPartition) {
		return kadm.TopicDetail{}, errTopicNotFound
	}

	if details.Err != nil {
		return kadm.TopicDetail{}, errors.Wrap(details.Err, "failed to get topic details")
	}

	return details, nil
}
