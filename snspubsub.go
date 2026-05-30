package snspubsup

import (
	"context"
	"fmt"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill-aws/sns"
	"github.com/ThreeDotsLabs/watermill-aws/sqs"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/aws/aws-sdk-go-v2/aws"
	amazonsns "github.com/aws/aws-sdk-go-v2/service/sns"
	amazonsqs "github.com/aws/aws-sdk-go-v2/service/sqs"
)

type SnsPubSub struct {
	Awscfg       *aws.Config
	Accountid    string
	Region       string
	SnsPublisher *sns.Publisher
	Sqsopts      []func(*amazonsqs.Options)
	Snsopts      []func(*amazonsns.Options)
	Logger       watermill.LoggerAdapter
}

func NewSnsPubSub(cfg *aws.Config, logger watermill.LoggerAdapter, accountid, region string, Sqsopts []func(*amazonsqs.Options), Snsopts []func(*amazonsns.Options)) *SnsPubSub {

	s := &SnsPubSub{
		Awscfg:  cfg,
		Sqsopts: Sqsopts,
		Snsopts: Snsopts,
		Accountid: accountid,
		Region: region,
		Logger:  logger,
	}

	s.CreatePublisher(accountid, region)
	return s
}

func (s *SnsPubSub) CreateSnsSubscriber(name string) (*sns.Subscriber, error) {
	topicResolver, err := sns.NewGenerateArnTopicResolver(s.Accountid, s.Region)
	if err != nil {
		return nil, err
	}

	subscriberConfig := sns.SubscriberConfig{
		AWSConfig:     *s.Awscfg,
		OptFns:        s.Snsopts,
		TopicResolver: topicResolver,
		GenerateSqsQueueName: func(ctx context.Context, snsTopic sns.TopicArn) (string, error) {
			topic, err := sns.ExtractTopicNameFromTopicArn(snsTopic)
			if err != nil {
				return "", err
			}

			return fmt.Sprintf("%v-%v", topic, name), nil
		},
	}

	sqsSubscriberConfig := sqs.SubscriberConfig{
		AWSConfig: *s.Awscfg,
		OptFns:    s.Sqsopts,
	}

	subscriber, err := sns.NewSubscriber(subscriberConfig, sqsSubscriberConfig, s.Logger)

	if err != nil {
		return nil ,err
	}
	

	return subscriber , nil
}

func (s *SnsPubSub) CreatePublisher(accountid, region string) error {

	topicResolver, err := sns.NewGenerateArnTopicResolver(accountid, region)
	if err != nil {
		return err
	}
	publisherConfig := sns.PublisherConfig{
		AWSConfig:     *s.Awscfg,
		OptFns:        s.Snsopts,
		TopicResolver: topicResolver,
	}

	publisher, err := sns.NewPublisher(publisherConfig, s.Logger)
	if err != nil {
		return err
	}

	s.SnsPublisher = publisher

	return nil
}

func (s SnsPubSub) CreateSqsConsumner(name string ,topic string) (<-chan *message.Message, error) {

	subscriber  ,err := s.CreateSnsSubscriber(name)

	if err!=nil{
		return nil ,err 
	}


	return subscriber.Subscribe(context.Background() , topic)

}

func (s SnsPubSub) PublishMessage(topic string, data []byte) error {

	msg := message.NewMessage(watermill.NewUUID(), data)

	return s.SnsPublisher.Publish(topic, msg)
}

func (s SnsPubSub) Close() error {
	if s.SnsPublisher != nil {

		return s.SnsPublisher.Close()
	}

	return nil
}
