'use strict';

/**
 * RabbitMQ Out Node
 * Publishes messages to a RabbitMQ exchange or queue
 */

module.exports = function(RED) {
    class RabbitMQOutNode {
        constructor(config) {
            RED.nodes.createNode(this, config);
            
            // Get the config node
            this.server = RED.nodes.getNode(config.server);
            if (!this.server) {
                this.status({ fill: 'red', shape: 'ring', text: 'error: missing config' });
                this.error('RabbitMQ server configuration is missing');
                return;
            }
            
            // Configuration
            this.name = config.name || 'RabbitMQ Out';
            this.exchange = config.exchange || ''; // Empty exchange means default exchange
            this.exchangeType = config.exchangeType || 'direct';
            this.routingKey = config.routingKey || '';
            this.queue = config.queue || ''; // If set, will publish directly to queue using default exchange
            this.persistent = config.persistent !== false; // Default to true
            this.mandatory = config.mandatory === true;
            this.immediate = config.immediate === true;
            this.contentType = config.contentType || 'application/octet-stream';
            this.durable = config.durable !== false; // Default to true
            this.autoDelete = config.autoDelete === true;
            
            // State
            this.channel = null;
            this.exchangeDeclared = false;
            this.queueDeclared = false;
            
            // Set up status
            this.updateStatus('yellow', 'ring', 'connecting');
            
            // Initialize the publisher
            this.initializePublisher();
            
            // Handle node close
            this.on('close', (done) => {
                this.cleanup(done);
            });
            
            // Handle incoming messages
            this.on('input', (msg, send, done) => {
                this.onInput(msg, send, done);
            });
        }
        
        async initializePublisher() {
            if (!this.server) return;
            
            try {
                // Get a channel for this publisher
                this.channel = await this.server.getChannel(`out-${this.id}`);
                
                // If we're using an exchange, check if it exists
                if (this.exchange) {
                    try {
                        await this.channel.checkExchange(
                            this.exchange,
                            this.exchangeType,
                            { durable: this.durable, autoDelete: this.autoDelete }
                        );
                    } catch (err) {
                        this.error(`Exchange '${this.exchange}' does not exist or is not accessible: ${err.message}`);
                        throw new Error(`Exchange '${this.exchange}' does not exist or is not accessible`);
                    }
                    this.exchangeDeclared = true;
                }
                
                // If we're publishing directly to a queue, check if it exists
                if (this.queue && !this.exchange) {
                    try {
                        await this.channel.checkQueue(this.queue);
                    } catch (err) {
                        this.error(`Queue '${this.queue}' does not exist or is not accessible: ${err.message}`);
                        throw new Error(`Queue '${this.queue}' does not exist or is not accessible`);
                    }
                    this.queueDeclared = true;
                }
                
                this.updateStatus('green', 'dot', 'connected');
                
            } catch (err) {
                this.error(`Failed to initialize publisher: ${err.message}`);
                this.updateStatus('red', 'ring', 'error: ' + err.message);
                this.scheduleReconnect();
            }
        }
        
        async onInput(msg, send, done) {
            if (!this.channel) {
                this.error('Not connected to RabbitMQ');
                if (done) done(new Error('Not connected to RabbitMQ'));
                return;
            }
            
            try {
                // Determine the message properties
                const properties = this.getMessageProperties(msg);
                
                // Determine the routing key
                const routingKey = this.getRoutingKey(msg);
                
                // Convert the payload to a buffer if it isn't already
                const content = this.convertToBuffer(msg.payload, properties.contentType);
                
                // Publish the message
                if (this.queue && !this.exchange) {
                    // Publish directly to a queue using the default exchange
                    await this.channel.sendToQueue(
                        this.queue,
                        content,
                        properties,
                        (err) => {
                            if (err) {
                                this.error(`Failed to publish message: ${err.message}`);
                                if (done) done(err);
                            } else if (done) {
                                done();
                            }
                        }
                    );
                } else {
                    // Publish to an exchange
                    await this.channel.publish(
                        this.exchange,
                        routingKey,
                        content,
                        properties,
                        (err) => {
                            if (err) {
                                this.error(`Failed to publish message: ${err.message}`);
                                if (done) done(err);
                            } else if (done) {
                                done();
                            }
                        }
                    );
                }
                
                // Update status to show activity
                this.updateStatus('green', 'dot', 'connected (sending)');
                
                // Reset status after a short delay
                if (this.statusTimer) clearTimeout(this.statusTimer);
                this.statusTimer = setTimeout(() => {
                    this.updateStatus('green', 'dot', 'connected');
                }, 1000);
                
            } catch (err) {
                this.error(`Error publishing message: ${err.message}`);
                if (done) done(err);
            }
        }
        
        getMessageProperties(msg) {
            // Start with default properties
            const properties = {
                contentType: this.contentType,
                contentEncoding: 'utf-8',
                deliveryMode: this.persistent ? 2 : 1, // 2 = persistent, 1 = non-persistent
                priority: 0,
                correlationId: msg.correlationId || msg.correlationid || undefined,
                replyTo: msg.replyTo || msg.replyto || undefined,
                expiration: msg.expiration || undefined,
                messageId: msg.messageId || msg.messageid || undefined,
                timestamp: msg.timestamp || Date.now(),
                type: msg.type || undefined,
                userId: msg.userId || msg.userid || undefined,
                appId: msg.appId || msg.appid || undefined,
                headers: {}
            };
            
            // Copy any headers from the message
            if (msg.headers && typeof msg.headers === 'object') {
                properties.headers = { ...msg.headers };
            }
            
            // Add any custom properties from msg.properties
            if (msg.properties && typeof msg.properties === 'object') {
                Object.assign(properties, msg.properties);
            }
            
            return properties;
        }
        
        getRoutingKey(msg) {
            // Priority for routing key:
            // 1. msg.topic
            // 2. node configuration (this.routingKey)
            // 3. empty string (default routing key)
            if (msg.topic !== undefined && msg.topic !== '') {
                return String(msg.topic);
            }
            return this.routingKey || '';
        }
        
        convertToBuffer(payload, contentType) {
            if (Buffer.isBuffer(payload)) {
                return payload;
            }
            
            // For text/JSON content types, stringify if needed
            if (typeof payload === 'object' && 
                (contentType === 'application/json' || 
                 contentType.startsWith('application/') && contentType.endsWith('+json'))) {
                return Buffer.from(JSON.stringify(payload));
            }
            
            // For other types, convert to string and then to buffer
            return Buffer.from(String(payload));
        }
        
        scheduleReconnect() {
            if (this.reconnectTimer) return;
            
            this.reconnectTimer = setTimeout(() => {
                this.reconnectTimer = null;
                this.initializePublisher();
            }, 5000); // Try to reconnect after 5 seconds
        }
        
        async cleanup(done) {
            // Clear any pending status update
            if (this.statusTimer) {
                clearTimeout(this.statusTimer);
                this.statusTimer = null;
            }
            
            // Clear any pending reconnect
            if (this.reconnectTimer) {
                clearTimeout(this.reconnectTimer);
                this.reconnectTimer = null;
            }
            
            // Update status
            this.updateStatus('grey', 'ring', 'disconnected');
            
            if (typeof done === 'function') {
                done();
            }
        }
        
        updateStatus(fill, shape, text) {
            this.status({ fill, shape, text });
        }
    }
    
    // Register the node type with Node-RED
    RED.nodes.registerType('rabbitmq out', RabbitMQOutNode);
};
