# SNS PubSub

A Go package that provides a simple wrapper around AWS SNS/SQS for publish-subscribe messaging patterns using the [Watermill](https://watermill.io/) library .

## Installation

```bash
go get github.com/Kelvin950/snspubsub
```

## Prerequisites

- AWS account with SNS and SQS permissions
- AWS credentials configured (via environment variables, IAM roles, or AWS config files)
- Go 1.24.4 or higher

## Usage

### Basic Setup

```go
package main

import (
    "context"
    "log"
    
    "github.com/Kelvin950/snspubsub"
    "github.com/ThreeDotsLabs/watermill"
    "github.com/aws/aws-sdk-go-v2/aws"
    "github.com/aws/aws-sdk-go-v2/config"
)

func main() {
    // Load AWS configuration
    cfg, err := config.LoadDefaultConfig(context.TODO())
    if err != nil {
        log.Fatal(err)
    }
    
    // Create logger
    logger := watermill.NewStdLogger(false, false)
    
    // Create SNS PubSub instance
    pubsub := snspubsup.NewSnsPubSub(&cfg, logger, "your-account-id", "us-east-1", nil, nil)
    defer pubsub.Close()
}
```

### Publishing Messages

```go
// Publish a message to a topic
data := []byte("Hello, World!")
err := pubsub.PublishMessage("my-topic", data)
if err != nil {
    log.Printf("Failed to publish message: %v", err)
}
```

### Subscribing to Messages

```go
// Subscribe to a topic and receive messages
messages, err := pubsub.CreateSqsConsumner("my-topic")
if err != nil {
    log.Printf("Failed to subscribe: %v", err)
    return
}

// Process incoming messages
go func() {
    for msg := range messages {
        log.Printf("Received message: %s", string(msg.Payload))
        
        // Acknowledge the message
        msg.Ack()
    }
}()
```

### Advanced Configuration

You can customize SNS and SQS options by providing option functions:

```go
import (
    amazonsns "github.com/aws/aws-sdk-go-v2/service/sns"
    amazonsqs "github.com/aws/aws-sdk-go-v2/service/sqs"
)

// SNS options
snsOpts := []func(*amazonsns.Options){
    func(o *amazonsns.Options) {
        // Custom SNS configuration
        o.Region = "us-west-2"
    },
}

// SQS options
sqsOpts := []func(*amazonsqs.Options){
    func(o *amazonsqs.Options) {
        // Custom SQS configuration
        o.Region = "us-west-2"
    },
}

pubsub := snspubsup.NewSnsPubSub(&cfg, logger, "your-account-id", "us-west-2", sqsOpts, snsOpts)
```

## API Reference

### Types

#### `SnsPubSub`
The main struct that provides SNS/SQS functionality.

```go
type SnsPubSub struct {
    Awscfg        *aws.Config
    SnsSubscriber *sns.Subscriber
    SnsPublisher  *sns.Publisher
    Sqsopts       []func(*amazonsqs.Options)
    Snsopts       []func(*amazonsns.Options)
    Logger        watermill.LoggerAdapter
}
```

### Functions

#### `NewSnsPubSub(cfg *aws.Config, logger watermill.LoggerAdapter, accountid, region string, sqsOpts []func(*amazonsqs.Options), snsOpts []func(*amazonsns.Options)) *SnsPubSub`
Creates a new SNS PubSub instance with both publisher and subscriber initialized.

**Parameters:**
- `cfg`: AWS configuration
- `logger`: Watermill logger adapter
- `accountid`: Your AWS account ID
- `region`: AWS region
- `sqsOpts`: Optional SQS configuration functions
- `snsOpts`: Optional SNS configuration functions

#### `(*SnsPubSub) PublishMessage(topic string, data []byte) error`
Publishes a message to the specified SNS topic.

#### `(*SnsPubSub) CreateSqsConsumner(topic string) (<-chan *message.Message, error)`
Creates a consumer for the specified topic and returns a channel of messages.

#### `(*SnsPubSub) Close() error`
Closes the publisher and subscriber connections.

## Example: Complete Pub/Sub Application

```go
package main

import (
    "context"
    "log"
    "time"
    
    "github.com/Kelvin950/snspubsub"
    "github.com/ThreeDotsLabs/watermill"
    "github.com/aws/aws-sdk-go-v2/config"
)

func main() {
    // Load AWS config
    cfg, err := config.LoadDefaultConfig(context.TODO())
    if err != nil {
        log.Fatal(err)
    }
    
    logger := watermill.NewStdLogger(false, false)
    
    // Initialize pubsub
    pubsub := snspubsup.NewSnsPubSub(&cfg, logger, "123456789012", "us-east-1", nil, nil)
    defer pubsub.Close()
    
    topicName := "test-topic"
    
    // Start subscriber
    messages, err := pubsub.CreateSqsConsumner(topicName)
    if err != nil {
        log.Fatal(err)
    }
    
    // Process messages
    go func() {
        for msg := range messages {
            log.Printf("Received: %s", string(msg.Payload))
            msg.Ack()
        }
    }()
    
    // Publish messages
    for i := 0; i < 5; i++ {
        message := fmt.Sprintf("Message %d", i)
        err := pubsub.PublishMessage(topicName, []byte(message))
        if err != nil {
            log.Printf("Failed to publish: %v", err)
        } else {
            log.Printf("Published: %s", message)
        }
        time.Sleep(time.Second)
    }
    
    // Keep running to receive messages
    time.Sleep(10 * time.Second)
}
```

## AWS Setup Requirements

1. **SNS Topics**: Topics will be created automatically when you publish to them
2. **SQS Queues**: Queues are created automatically with the same name as the topic
3. **IAM Permissions**: Ensure your AWS credentials have the following permissions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "sns:Publish",
                "sns:CreateTopic",
                "sns:Subscribe",
                "sqs:CreateQueue",
                "sqs:ReceiveMessage",
                "sqs:DeleteMessage",
                "sqs:GetQueueAttributes"
            ],
            "Resource": "*"
        }
    ]
}
```

## Dependencies

- [Watermill](https://github.com/ThreeDotsLabs/watermill) - Event streaming library
- [Watermill AWS](https://github.com/ThreeDotsLabs/watermill-aws) - AWS adapters for Watermill
- [AWS SDK Go v2](https://github.com/aws/aws-sdk-go-v2) - Official AWS SDK

## License

This project is open source and available under the [MIT License](LICENSE).

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Known Issues

- Method name `CreateSqsConsumner` has a typo (should be `CreateSqsConsumer`)
- Mixed use of pointer and value receivers
- Consider adding input validation for account ID and region parameters