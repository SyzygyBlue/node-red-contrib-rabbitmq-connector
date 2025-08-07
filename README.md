# Node-RED RabbitMQ Connector

[![GitHub version](https://img.shields.io/github/v/tag/SyzygyBlue/node-red-contrib-rabbitmq-connector?label=latest%20version)](https://github.com/SyzygyBlue/node-red-contrib-rabbitmq-connector)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Node-RED](https://img.shields.io/badge/Node--RED-Compatible-red)](https://nodered.org/)

A robust and reliable RabbitMQ connector for Node-RED that provides essential messaging capabilities with a clean and intuitive interface. This module is designed to be simple to use while providing powerful features for message processing and queue management.

## Features

- **Easy Configuration**: Simple setup with connection pooling and automatic reconnection
- **Flexible Publishing**: Publish to exchanges with routing keys or directly to queues
- **Reliable Consumption**: Support for manual message acknowledgment and consumer management
- **Message Retry Handling**: Built-in support for max retries and dead letter queue integration
- **Queue Control**: Pause/resume consumers, get queue stats, and manage dead letter queues
- **Lightweight**: Focused on core functionality without unnecessary complexity
- **Comprehensive Debugging**: Detailed logging for troubleshooting message flows

## Installation

Install directly from your Node-RED user directory (typically `~/.node-red`):

```bash
npm install node-red-contrib-rabbitmq-connector
```

Or install via the Node-RED palette manager:

1. Open Node-RED
2. Go to the palette manager (hamburger menu > Manage palette)
3. Search for `node-red-contrib-rabbitmq-connector`
4. Click "Install"

## Nodes

### RabbitMQ Config

Configuration node that manages the connection to a RabbitMQ server.

**Configuration:**
- **Name**: A name for this connection
- **Host**: RabbitMQ server hostname (default: localhost)
- **Port**: RabbitMQ server port (default: 5672)
- **Virtual Host**: RabbitMQ virtual host (default: /)
- **Username**: Authentication username (default: guest)
- **Password**: Authentication password (default: guest)
- **Heartbeat**: Connection heartbeat in seconds (default: 60)
- **Connection Timeout**: Connection timeout in milliseconds (default: 10000)
- **Reconnect Time**: Time to wait before reconnecting after connection loss (default: 5000ms)

### RabbitMQ In

Consumes messages from a RabbitMQ queue.

**Inputs:**
- None (automatically receives messages from the configured queue)

**Outputs:**
- `msg.payload`: The message content (automatically parsed if JSON)
- `msg.topic`: The routing key or exchange name
- `msg.rabbitmq`: Raw message details (fields, properties, content)
- `msg.ack()`: Function to acknowledge the message (if manual ack is enabled)
- `msg.nack()`: Function to negatively acknowledge the message
- `msg.reject()`: Function to reject the message

**Configuration:**
- **Name**: Node name
- **Server**: RabbitMQ server configuration
- **Queue**: Name of the queue to consume from
- **Manual Acknowledgment**: Enable to manually ack/nack messages
- **Max Retries**: Maximum number of delivery attempts before rejecting a message (0 for unlimited)
- **Prefetch Count**: Maximum number of unacknowledged messages to receive
- **Queue Options**:
  - **Durable**: Queue survives broker restarts
  - **Exclusive**: Only this connection can access the queue
  - **Auto-Delete**: Queue is deleted when the last consumer unsubscribes

### RabbitMQ Out

Publishes messages to a RabbitMQ exchange or queue.

**Inputs:**
- `msg.payload`: The message to send (will be stringified if an object)
- `msg.topic`: Used as routing key if not specified in node config
- `msg.properties`: Message properties (headers, correlationId, etc.)

**Configuration:**
- **Name**: Node name
- **Server**: RabbitMQ server configuration
- **Exchange**: Name of the exchange to publish to (leave empty for default exchange)
- **Exchange Type**: Type of exchange (direct, topic, fanout, headers)
- **Routing Key**: Routing key for the message
- **OR Queue**: If specified, publishes directly to this queue using the default exchange
- **Persistent**: Enable message persistence
- **Mandatory**: Return message if it can't be routed to a queue
- **Content Type**: MIME type of the message content (default: application/json)

### RabbitMQ Control

Provides control operations for RabbitMQ queues.

**Inputs:**
- `msg.operation`: Override the configured operation
- `msg.queue`: Override the configured queue name
- `msg.count`: For replayDlq, number of messages to replay

**Outputs:**
- `msg.payload`: Operation result
- `msg.topic`: Queue name
- `msg.operation`: The operation that was performed
- `msg.success`: Boolean indicating if the operation was successful

**Operations:**
- **Get Queue Status**: Returns queue information (message count, consumer count, etc.)
- **Pause Queue**: Pauses message consumption from the queue
- **Resume Queue**: Resumes message consumption from the queue
- **Purge Queue**: Removes all messages from the queue
- **Get DLQ Status**: Returns dead letter queue information
- **Purge DLQ**: Removes all messages from the dead letter queue
- **Replay DLQ**: Moves messages from DLQ back to the original queue
- **List Queues**: Lists all queues on the server (requires management plugin)

## Example Flows

### Basic Publish/Subscribe

1. Add a **RabbitMQ Config** node and configure your RabbitMQ connection
2. Add a **RabbitMQ In** node:
   - Set Server to your config node
   - Set Queue to "test.queue"
   - Connect to a Debug node to see incoming messages
3. Add a **RabbitMQ Out** node:
   - Set Server to your config node
   - Set Exchange to "test.exchange"
   - Set Routing Key to "test.key"
4. Add an Inject node connected to the RabbitMQ Out node
5. Deploy and click the Inject node to send a message

### Queue Control

1. Add a **RabbitMQ Control** node
2. Set Server to your config node
3. Set Operation to "Get Queue Status"
4. Set Queue to "test.queue"
5. Connect to a Debug node to see the queue status

## Error Handling

- Connection errors are automatically handled with automatic reconnection
- Failed message processing in the In node can be handled with try/catch and manual ack/nack
- The Control node provides error information in the output message when operations fail

## Message Retry and Dead Letter Queue

The RabbitMQ In node includes built-in support for message retry handling and dead letter queues (DLQ).

### Configuring Max Retries

1. In the RabbitMQ In node settings, enable **Manual Acknowledgment**
2. Set **Max Retries** to the maximum number of delivery attempts before rejecting a message
3. (Recommended) Configure a dead letter exchange/queue in RabbitMQ to handle rejected messages

### How It Works

1. When a message is nacked with `requeue=true`, RabbitMQ will redeliver it with an incremented `x-delivery-count` header
2. The node checks this header against the configured **Max Retries** value
3. If the retry limit is exceeded, the message is rejected with `requeue=false`
4. If a dead letter exchange is configured in RabbitMQ, the message will be routed there

### Example Flow with Retry Logic

```json
[{
    "id": "rabbitmq-in",
    "type": "rabbitmq-in",
    "z": "flow-1",
    "name": "Consumer",
    "server": "rabbitmq-server",
    "queue": "my-queue",
    "ack": true,
    "maxRetries": 3,
    "prefetch": 10,
    "durable": true,
    "exclusive": false,
    "autoDelete": false,
    "noLocal": false,
    "x": 300,
    "y": 200,
    "wires": [["debug-output"]]
}]
```

## Development

### Prerequisites

- Node.js 16.x or later
- npm 7.x or later
- RabbitMQ server (for local development)

### Development Setup

1. Clone the repository:
   ```bash
   git clone git@github.com:SyzygyBlue/node-red-contrib-rabbitmq-connector.git
   cd node-red-contrib-rabbitmq-connector
   ```

2. Install dependencies:
   ```bash
   npm install
   ```

3. Link the package for local development:
   ```bash
   npm link
   ```

4. In your Node-RED user directory, link the package:
   ```bash
   cd ~/.node-red
   npm link node-red-contrib-rabbitmq-connector
   ```

### Running Tests

```bash
npm test
```

### Building for Production

```bash
npm run build
```

## Contributing

Contributions are welcome! Please follow these steps:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

MIT
