'use strict';

/**
 * RabbitMQ In Node
 * Subscribes to a RabbitMQ queue and emits messages to the flow
 */

module.exports = function(RED) {
    class RabbitMQInNode {
        constructor(config) {
            RED.nodes.createNode(this, config);
            
            // Get the config node
            this.server = RED.nodes.getNode(config.server);
            if (!this.server) {
                this.error('RabbitMQ server configuration is missing');
                return;
            }
            
            // Configuration
            this.queue = config.queue || '';
            this.ack = config.ack === true;
            this.prefetch = parseInt(config.prefetch) || 10;
            this.maxRetries = parseInt(config.maxRetries) || 0; // 0 means unlimited
            
            // OBVIOUS DEBUG - THIS SHOULD APPEAR IN LOGS
            this.warn(`=== IN-NODE CODE LOADED - MAX RETRIES: ${this.maxRetries} ===`);
            this.debug(`=== CONFIGURATION LOADED ===`);
            this.debug(`Max retries parsed: ${this.maxRetries} (from ${config.maxRetries})`);
            this.debug(`Type of maxRetries: ${typeof this.maxRetries}`);
            this.durable = config.durable !== false; // Default to true
            this.exclusive = config.exclusive === true;
            this.autoDelete = config.autoDelete === true;
            this.noLocal = config.noLocal === true;
            this.noAck = !this.ack; // noAck is the opposite of ack
            this.msgProperties = config.msgProperties === '2';
            
            // State
            this.consumerTag = null;
            this.channel = null;
            this.isPaused = false;
            this.messageQueue = [];
            this.processing = 0;
            
            // Set up status
            this.updateStatus('yellow', 'ring', 'connecting');
            
            // Initialize the consumer when the node is ready
            this.initializeConsumer();
            
            // Handle node close
            this.on('close', (done) => {
                this.cleanup(done);
            });
        }
        
        async initializeConsumer() {
            if (!this.server) return;
            
            try {
                // Get a channel for this consumer
                this.channel = await this.server.getChannel(`in-${this.id}`);
                
                // Set prefetch if needed
                if (this.ack) {
                    await this.channel.prefetch(this.prefetch);
                }
                
                // Check if the queue exists without declaring it
                try {
                    await this.channel.checkQueue(this.queue);
                } catch (err) {
                    this.error(`Queue '${this.queue}' does not exist or is not accessible: ${err.message}`);
                    throw new Error(`Queue '${this.queue}' does not exist or is not accessible`);
                }
                
                // Start consuming messages
                const consumerOptions = {
                    noAck: this.noAck,
                    noLocal: this.noLocal
                };
                
                const result = await this.channel.consume(
                    this.queue,
                    this.handleMessage.bind(this),
                    consumerOptions
                );
                
                this.consumerTag = result.consumerTag;
                this.updateStatus('green', 'dot', `connected to ${this.queue}`);
                
            } catch (err) {
                this.error(`Failed to initialize consumer: ${err.message}`);
                this.updateStatus('red', 'ring', 'error: ' + err.message);
                this.scheduleReconnect();
            }
        }
        
        handleMessage(msg) {
            if (!msg) {
                // Consumer was cancelled by RabbitMQ (e.g., queue was deleted)
                this.warn('Consumer was cancelled by RabbitMQ');
                this.updateStatus('red', 'ring', 'consumer cancelled');
                this.scheduleReconnect();
                return;
            }
            
            if (this.isPaused) {
                // If paused, queue the message for later processing
                this.messageQueue.push(msg);
                this.updateStatus('yellow', 'dot', `paused (${this.messageQueue.length} queued)`);
                return;
            }
            
            // Process the message
            this.processMessage(msg);
        }
        
        async processMessage(msg) {
            this.processing++;
            
            try {
                // Parse the message content based on content type
                const contentType = msg.properties.contentType || 'application/octet-stream';
                
                // Add debugging information
                this.debug(`Received message with content type: ${contentType}`);
                this.debug(`Message content (first 100 chars): ${msg.content.toString().substring(0, 100)}`);
                this.debug(`Message fields: ${JSON.stringify(msg.fields)}`);
                this.debug(`Message properties: ${JSON.stringify(msg.properties)}`);
                
                const payload = this.parseMessageContent(msg.content, contentType);
                
                // Add debugging for parsed payload
                this.debug(`Parsed payload type: ${typeof payload}`);
                if (typeof payload === 'string') {
                    this.debug(`Parsed payload (first 100 chars): ${payload.substring(0, 100)}`);
                } else if (Buffer.isBuffer(payload)) {
                    this.debug(`Parsed payload is Buffer with length: ${payload.length}`);
                } else {
                    this.debug(`Parsed payload is object: ${JSON.stringify(payload).substring(0, 100)}`);
                }
                
                // Get actual retry count from RabbitMQ headers
                const deliveryCount = msg.properties?.headers?.['x-delivery-count'] || 0;
                
                // Create the message object with acknowledgment functions
                this.debug(`=== PROCESSING NEW MESSAGE ===`);
                this.debug(`Message deliveryTag: ${msg.fields.deliveryTag}`);
                this.debug(`Message redelivered: ${msg.fields.redelivered}`);
                this.debug(`Message x-delivery-count: ${msg.properties.headers['x-delivery-count']}`);
                
                const message = {
                    payload: payload,
                    topic: this.topic || '',
                    rabbitmq: {
                        fields: msg.fields,
                        properties: msg.properties,
                        content: msg.content
                    }
                };
                
                // Add acknowledgment functions if manual acknowledgment is enabled
                // We attach these as _ack, _nack, _reject to avoid conflict with msg.ack property used for manual mode
                if (this.ack) {
                    // Extract deliveryTag explicitly to avoid closure issues
                    const deliveryTag = msg.fields && msg.fields.deliveryTag;
                    this.debug(`Extracted deliveryTag for ack functions: ${deliveryTag}, type: ${typeof deliveryTag}`);
                    
                    message._ack = (allUpTo = false) => {
                        // Debugging: log deliveryTag information
                        this.debug(`=== IN-NODE ACK FUNCTION CALLED ===`);
                        this.debug(`Ack function called - deliveryTag: ${deliveryTag}, type: ${typeof deliveryTag}`);
                        this.debug(`Ack parameters: allUpTo=${allUpTo}`);
                        // Ensure deliveryTag is a valid number before calling channel method
                        if (this.channel && deliveryTag !== undefined && deliveryTag !== null && typeof deliveryTag === 'number') {
                            this.debug(`Calling channel.ack with deliveryTag: ${deliveryTag}, allUpTo: ${allUpTo}`);
                            this.debug(`=== EXECUTING CHANNEL.ACK NOW ===`);
                            const result = this.channel.ack(msg, allUpTo);
                            this.debug(`=== CHANNEL.ACK COMPLETED ===`);
                            return result;
                        } else {
                            this.warn(`Cannot ack message - invalid deliveryTag: ${deliveryTag}`);
                            this.debug(`=== CHANNEL.ACK FAILED - INVALID DELIVERYTAG ===`);
                        }
                    };
                    
                    message._nack = (allUpTo = false, requeue = true) => {
                        // Debugging: log deliveryTag information
                        this.debug(`=== IN-NODE NACK FUNCTION CALLED ===`);
                        
                        // Check max retries limit
                        const currentRetries = msg.properties?.headers?.['x-delivery-count'] || 0;
                        const maxRetries = this.maxRetries;
                        
                        this.debug(`=== MAX RETRIES CHECK ===`);
                        this.debug(`Current retries (x-delivery-count): ${currentRetries}`);
                        this.debug(`Max retries configured: ${maxRetries}`);
                        this.debug(`Should enforce: ${maxRetries > 0 && currentRetries >= maxRetries}`);
                        
                        if (maxRetries > 0 && currentRetries >= maxRetries) {
                            this.debug(`Max retries (${maxRetries}) exceeded, forcing reject instead of nack`);
                            this.warn(`Message exceeded max retries (${maxRetries}), rejecting`);
                            
                            // Force reject instead of nack to prevent infinite loop
                            if (this.channel && msg) {
                                this.debug(`Calling channel.reject due to max retries exceeded`);
                                const result = this.channel.reject(msg, false); // Don't requeue
                                this.debug(`=== CHANNEL.REJECT COMPLETED (max retries exceeded) ===`);
                                return result;
                            }
                            return;
                        }
                        
                        this.debug(`Nack function called - deliveryTag: ${deliveryTag}, type: ${typeof deliveryTag}`);
                        this.debug(`Current retries: ${currentRetries}, max retries: ${maxRetries}`);
                        this.debug(`Nack parameters: allUpTo=${allUpTo}, requeue=${requeue}`);
                        
                        // Ensure deliveryTag is a valid number before calling channel method
                        if (this.channel && deliveryTag !== undefined && deliveryTag !== null && typeof deliveryTag === 'number') {
                            this.debug(`Calling channel.nack with deliveryTag: ${deliveryTag}, allUpTo=${allUpTo}, requeue=${requeue}`);
                            this.debug(`=== EXECUTING CHANNEL.NACK NOW ===`);
                            const result = this.channel.nack(msg, allUpTo, requeue);
                            this.debug(`=== CHANNEL.NACK COMPLETED ===`);
                            return result;
                        } else {
                            this.warn(`Cannot nack message - invalid deliveryTag: ${deliveryTag}`);
                            this.debug(`=== CHANNEL.NACK FAILED - INVALID DELIVERYTAG ===`);
                        }
                    };
                    
                    message._reject = (requeue = false) => {
                        // Debugging: log deliveryTag information
                        this.debug(`=== IN-NODE REJECT FUNCTION CALLED ===`);
                        this.debug(`Reject function called - deliveryTag: ${deliveryTag}, type: ${typeof deliveryTag}`);
                        this.debug(`Reject parameters: requeue=${requeue}`);
                        // Ensure deliveryTag is a valid number before calling channel method
                        if (this.channel && deliveryTag !== undefined && deliveryTag !== null && typeof deliveryTag === 'number') {
                            this.debug(`Calling channel.reject with deliveryTag: ${deliveryTag}, requeue=${requeue}`);
                            this.debug(`=== EXECUTING CHANNEL.REJECT NOW ===`);
                            const result = this.channel.reject(msg, requeue);
                            this.debug(`=== CHANNEL.REJECT COMPLETED ===`);
                            return result;
                        } else {
                            this.warn(`Cannot reject message - invalid deliveryTag: ${deliveryTag}`);
                            this.debug(`=== CHANNEL.REJECT FAILED - INVALID DELIVERYTAG ===`);
                        }
                    };
                }
                
                // Send the message
                this.send(message);
                
                // If auto acknowledgment is enabled, acknowledge the message immediately
                if (!this.ack && this.channel) {
                    try {
                        await this.channel.ack(msg);
                    } catch (err) {
                        this.error(`Failed to acknowledge message: ${err.message}`);
                    }
                }
                
            } catch (err) {
                this.error(`Error processing message: ${err.message}`);
                
                // If we're acknowledging messages manually, nack on error
                if (this.ack && this.channel) {
                    try {
                        await this.channel.nack(msg, false, false); // Don't requeue on error
                    } catch (nackErr) {
                        this.error(`Failed to nack message after error: ${nackErr.message}`);
                    }
                }
            } finally {
                this.processing--;
                this.processMessageQueue();
            }
        }
        
        parseMessageContent(content, contentType) {
            if (!content) return null;
            
            // If content is already a string, return it as is
            if (typeof content === 'string') {
                return content;
            }
            
            // Convert buffer to string for processing
            const contentStr = content.toString();
            
            // Try to parse as JSON if content-type is application/json or looks like JSON
            if (contentType === 'application/json' || 
                (contentType && contentType.includes('json')) ||
                (contentStr.startsWith('{') || contentStr.startsWith('['))) {
                try {
                    return JSON.parse(contentStr);
                } catch (e) {
                    // If parsing as JSON fails, check content type
                    if (contentType === 'application/json' || 
                        (contentType && contentType.includes('json'))) {
                        // Even if JSON parsing fails, for JSON content type return as string
                        return contentStr;
                    }
                }
            }
            
            // For text content types, return as string
            if (contentType && 
                (contentType.startsWith('text/') || 
                 contentType.includes('text') ||
                 contentType.includes('xml') ||
                 contentType.includes('csv'))) {
                return contentStr;
            }
            
            // Try to detect if content is text or binary
            // If it looks like text (printable characters), return as string
            if (this.isLikelyText(contentStr)) {
                return contentStr;
            }
            
            // For binary content or when in doubt, return as Buffer
            return content;
        }
        
        async processMessageQueue() {
            if (this.isPaused || this.messageQueue.length === 0) return;
            
            // Process messages in the queue until we're paused or the queue is empty
            while (!this.isPaused && this.messageQueue.length > 0) {
                const msg = this.messageQueue.shift();
                this.processMessage(msg);
            }
            
            // Update status if we've processed all messages
            if (this.messageQueue.length === 0) {
                this.updateStatus('green', 'dot', `connected to ${this.queue}`);
            }
        }
        
        // Helper method to determine if content is likely text
        isLikelyText(str) {
            // Check if string contains mostly printable characters
            // This is a simple heuristic and may need adjustment
            const printableChars = str.match(/[\x20-\x7E\n\r\t]/g);
            if (!printableChars) return false;
            
            // If more than 90% of characters are printable, consider it text
            return (printableChars.length / str.length) > 0.9;
        }
        
        // Control methods that can be called from the control node
        pause() {
            if (!this.isPaused) {
                this.isPaused = true;
                this.updateStatus('yellow', 'dot', `paused (${this.messageQueue.length} queued)`);
                return true;
            }
            return false;
        }
        
        resume() {
            if (this.isPaused) {
                this.isPaused = false;
                this.updateStatus('green', 'dot', `connected to ${this.queue}`);
                this.processMessageQueue();
                return true;
            }
            return false;
        }
        
        getQueueStatus() {
            return {
                queue: this.queue,
                consumerCount: this.consumerTag ? 1 : 0,
                messageCount: this.messageQueue.length,
                processing: this.processing,
                state: this.isPaused ? 'paused' : 'running'
            };
        }
        
        scheduleReconnect() {
            if (this.reconnectTimer) return;
            
            this.reconnectTimer = setTimeout(() => {
                this.reconnectTimer = null;
                this.initializeConsumer();
            }, 5000); // Try to reconnect after 5 seconds
        }
        
        async cleanup(done) {
            // Cancel the consumer if it exists
            if (this.channel && this.consumerTag) {
                try {
                    await this.channel.cancel(this.consumerTag);
                } catch (err) {
                    this.error(`Failed to cancel consumer: ${err.message}`);
                }
                this.consumerTag = null;
            }
            
            // Clear any pending reconnect
            if (this.reconnectTimer) {
                clearTimeout(this.reconnectTimer);
                this.reconnectTimer = null;
            }
            
            // Clear the message queue
            this.messageQueue = [];
            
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
    RED.nodes.registerType('rabbitmq in', RabbitMQInNode);
};
