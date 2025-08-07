'use strict';

/**
 * RabbitMQ Acknowledgment Node
 * 
 * Provides safe message acknowledgment with transaction registry
 * to prevent duplicate acknowledgments and channel closed errors.
 */

module.exports = function(RED) {
    // Transaction registry to track message acknowledgments
    class TransactionRegistry {
        constructor() {
            this.registry = new Map();
            this.cleanupInterval = setInterval(() => this.cleanup(), 5 * 60 * 1000); // Clean up every 5 minutes
        }
        
        // Generate a unique key for a message
        getMessageKey(msg) {
            if (!msg || !msg.rabbitmq || !msg.rabbitmq.fields) return null;
            
            const fields = msg.rabbitmq.fields;
            return `${fields.deliveryTag}-${fields.consumerTag || ''}-${fields.exchange || ''}-${fields.routingKey || ''}`;
        }
        
        // Check if a message has already been processed
        isProcessed(key) {
            return this.registry.has(key);
        }
        
        // Mark a message as processed
        markProcessed(key, result = true) {
            if (!key) return;
            this.registry.set(key, { 
                timestamp: Date.now(),
                result: result
            });
        }
        
        // Clean up old entries to prevent memory leaks
        cleanup(maxAge = 30 * 60 * 1000) { // Default: 30 minutes
            const now = Date.now();
            for (const [key, entry] of this.registry.entries()) {
                if (now - entry.timestamp > maxAge) {
                    this.registry.delete(key);
                }
            }
        }
        
        // Clear the registry
        clear() {
            this.registry.clear();
        }
        
        // Get registry stats
        getStats() {
            return {
                size: this.registry.size,
                oldest: this.registry.size > 0 
                    ? Date.now() - Math.min(...Array.from(this.registry.values()).map(e => e.timestamp))
                    : 0
            };
        }
    }
    
    // Create a shared transaction registry instance
    const transactionRegistry = new TransactionRegistry();
    
    // Acknowledgment node implementation
    class RabbitMQAckNode {
        constructor(config) {
            RED.nodes.createNode(this, config);
            
            // Configuration
            this.name = config.name || 'RabbitMQ Ack';
            this.action = config.action || 'ack'; // 'ack', 'nack', 'reject', or 'manual'
            this.requeue = config.requeue !== undefined ? config.requeue : true;
            this.allUpTo = config.allUpTo !== undefined ? config.allUpTo : false;
            this.maxRedeliveries = parseInt(config.maxRedeliveries) || 0; // 0 = unlimited
            this.dlqQueue = config.dlqQueue || '';
            
            // Set up status
            this.updateStatus('blue', 'ring', 'ready');
            
            // Handle incoming messages
            this.on('input', (msg, send, done) => {
                this.onInput(msg, send, done);
            });
            
            // Clean up on node removal
            this.on('close', (done) => {
                this.cleanup(done);
            });
            
            // Register status handler
            if (this.server) {
                this.server.on('status', (status) => {
                    this.updateStatus(status.fill, status.shape, status.text);
                });
            }
        }
        
        async onInput(msg, send, done) {
            try {
                // Check if we have a valid message with RabbitMQ metadata
                if (!msg.rabbitmq || !msg.rabbitmq.fields) {
                    this.warn('Received message without RabbitMQ metadata');
                    if (done) done();
                    return;
                }
                
                // Check if manual acknowledgment is required
                if (msg.rabbitmq.fields.noAck) {
                    this.debug('Message has noAck=true, skipping acknowledgment');
                    if (done) done();
                    return;
                }
                
                // Determine the action to take
                let action = this.action;
                let requeue = this.requeue;
                let allUpTo = this.allUpTo;
                
                // For manual action, check msg.ack
                if (action === 'manual') {
                    if (msg.ack !== undefined) {
                        // Use the value from msg.ack
                        if (typeof msg.ack === 'string') {
                            action = msg.ack.toLowerCase();
                        } else if (typeof msg.ack === 'boolean') {
                            action = msg.ack ? 'ack' : 'nack';
                        } else {
                            action = 'nack'; // Default to nack if invalid
                        }
                    } else {
                        // Default to nack if msg.ack is not set
                        action = 'nack';
                    }
                    
                    // Handle redelivery logic
                    if (action === 'nack') {
                        // The ack-node just executes the specified action
                        requeue = true; // Always requeue for nack as specified
                    } else if (action === 'reject') {
                        requeue = false; // Always drop for reject
                    } else if (action === 'ack') {
                        requeue = false; // Always ack
                    }
                }
                
                // Get a unique key for this message
                const messageKey = transactionRegistry.getMessageKey(msg);
                
                // Check if we've already processed this message
                if (messageKey && transactionRegistry.isProcessed(messageKey)) {
                    this.debug(`Message already processed (${action}): ${messageKey}`);
                    if (done) done();
                    return;
                }
                
                // Mark the message as processed before attempting the acknowledgment
                // to prevent duplicate processing in case of retries
                if (messageKey) {
                    transactionRegistry.markProcessed(messageKey, action === 'ack');
                }
                
                // Get the acknowledgment functions from the message
                const { ack, nack, reject } = this.getAckFunctions(msg);
                
                // Execute the appropriate acknowledgment action
                this.debug(`=== ACKNOWLEDGMENT EXECUTION START ===`);
                this.debug(`Executing acknowledgment action: ${action}, allUpTo: ${allUpTo}, requeue: ${requeue}`);
                this.debug(`Ack functions available - ack: ${!!ack}, nack: ${!!nack}, reject: ${!!reject}`);
                this.debug(`DLQ behavior: action=${action}, requeue=${requeue}`);
                this.debug(`Note: DLQ routing depends on queue configuration, not this module`);
                
                switch (action) {
                    case 'ack':
                        this.debug(`Attempting ACK - action: ${action}`);
                        if (ack) {
                            this.debug('ACK function found - executing');
                            this.debug(`Ack parameters: allUpTo=${allUpTo}`);
                            this.debug('=== CALLING ACK NOW ===');
                            await ack(allUpTo);
                            this.updateStatus('green', 'dot', 'Acknowledged');
                            this.debug('=== ACK COMPLETED ===');
                        } else {
                            this.warn('Ack function not available');
                            this.debug('=== ACK FAILED - FUNCTION NOT AVAILABLE ===');
                        }
                        break;
                        
                    case 'nack':
                        this.debug(`Attempting NACK - action: ${action}`);
                        if (nack) {
                            this.debug('NACK function found - executing');
                            this.debug(`Nack parameters: allUpTo=${allUpTo}, requeue=${requeue}`);
                            this.debug('=== CALLING NACK NOW ===');
                            await nack(allUpTo, requeue);
                            this.updateStatus('yellow', 'dot', `Nacked (requeue: ${requeue})`);
                            this.debug('=== NACK COMPLETED ===');
                        } else {
                            this.warn('Nack function not available');
                            this.debug('=== NACK FAILED - FUNCTION NOT AVAILABLE ===');
                        }
                        break;
                        
                    case 'reject':
                        this.debug(`Attempting REJECT - action: ${action}`);
                        if (reject) {
                            this.debug('REJECT function found - executing');
                            this.debug(`Reject parameters: requeue=${requeue}`);
                            this.debug('=== CALLING REJECT NOW ===');
                            await reject(requeue);
                            this.updateStatus('red', 'ring', `Rejected (requeue: ${requeue})`);
                            this.debug('=== REJECT COMPLETED ===');
                        } else {
                            this.warn('Reject function not available');
                            this.debug('=== REJECT FAILED - FUNCTION NOT AVAILABLE ===');
                        }
                        break;
                        
                    case 'dlq':
                        // Send message to DLQ
                        if (this.dlqQueue && msg.rabbitmq.channel) {
                            try {
                                // Add DLQ metadata
                                msg.rabbitmq.dlqReason = 'maxRedeliveriesExceeded';
                                msg.rabbitmq.originalQueue = msg.rabbitmq.fields.routingKey;
                                
                                // Publish to DLQ
                                await msg.rabbitmq.channel.sendToQueue(
                                    this.dlqQueue,
                                    Buffer.from(JSON.stringify(msg)),
                                    { persistent: true }
                                );
                                
                                // Ack the original message
                                if (ack) {
                                    await ack(allUpTo);
                                    this.updateStatus('orange', 'ring', 'Sent to DLQ');
                                }
                            } catch (err) {
                                this.error(`Failed to send message to DLQ: ${err.message}`);
                                // If DLQ fails, reject the original message
                                if (reject) {
                                    await reject(false);
                                }
                            }
                        } else {
                            this.warn('DLQ not configured or channel not available');
                            // If no DLQ, reject the message
                            if (reject) {
                                await reject(false);
                            }
                        }
                        break;
                        
                    default:
                        this.warn(`Unknown action: ${action}`);
                }
                
                // Reset status after a short delay
                this.resetStatus(2000);
                
                // Forward the message
                send(msg);
                
                if (done) done();
                
            } catch (err) {
                this.error(`Error processing acknowledgment: ${err.message}`);
                
                // If we failed to process the message, we should unmark it
                // so it can be retried (if using a retry mechanism)
                const messageKey = transactionRegistry.getMessageKey(msg);
                if (messageKey) {
                    transactionRegistry.registry.delete(messageKey);
                }
                
                // Forward the message even if acknowledgment failed
                send([null, { ...msg, error: err.message }]);
                
                if (done) done(err);
            }
        }
        
        // Extract acknowledgment functions from the message
        getAckFunctions(msg) {
            // First, check if the message has direct ack/nack methods (with underscore prefix to avoid conflict)
            if (msg._ack && typeof msg._ack === 'function' &&
                msg._nack && typeof msg._nack === 'function' &&
                msg._reject && typeof msg._reject === 'function') {
                return {
                    ack: msg._ack.bind(msg),
                    nack: msg._nack.bind(msg),
                    reject: msg._reject.bind(msg)
                };
            }
            
            // Check for direct ack/nack methods (legacy support)
            if (msg.ack && typeof msg.ack === 'function' &&
                msg.nack && typeof msg.nack === 'function' &&
                msg.reject && typeof msg.reject === 'function') {
                return {
                    ack: msg.ack.bind(msg),
                    nack: msg.nack.bind(msg),
                    reject: msg.reject.bind(msg)
                };
            }
            
            // If not, check if we have the raw message with channel
            if (msg.rabbitmq && msg.rabbitmq.raw && msg.rabbitmq.channel) {
                const channel = msg.rabbitmq.channel;
                const deliveryTag = msg.rabbitmq.fields && msg.rabbitmq.fields.deliveryTag;
                
                // Only create ack functions if we have a valid deliveryTag
                if (deliveryTag !== undefined) {
                    return {
                        ack: (allUpTo) => channel.ack(deliveryTag, allUpTo),
                        nack: (allUpTo, requeue) => channel.nack(deliveryTag, allUpTo, requeue),
                        reject: (requeue) => channel.reject(deliveryTag, requeue)
                    };
                }
            }
            
            // No acknowledgment functions available
            return { ack: null, nack: null, reject: null };
        }
        
        resetStatus(delay = 2000) {
            if (this.statusTimer) clearTimeout(this.statusTimer);
            this.statusTimer = setTimeout(() => {
                this.updateStatus('blue', 'ring', 'ready');
            }, delay);
        }
        
        cleanup(done) {
            if (this.statusTimer) {
                clearTimeout(this.statusTimer);
                this.statusTimer = null;
            }
            
            if (typeof done === 'function') {
                done();
            }
        }
        
        updateStatus(fill, shape, text) {
            this.status({ fill, shape, text });
        }
    }
    
    // Register the node type with Node-RED
    RED.nodes.registerType('rabbitmq ack', RabbitMQAckNode);
    
    // Add a status endpoint for debugging
    if (RED.httpAdmin) {
        RED.httpAdmin.get('/rabbitmq-ack/registry-stats', RED.auth.needsPermission('rabbitmq.read'), (req, res) => {
            res.json(transactionRegistry.getStats());
        });
        
        RED.httpAdmin.post('/rabbitmq-ack/clear-registry', RED.auth.needsPermission('rabbitmq.write'), (req, res) => {
            transactionRegistry.clear();
            res.json({ success: true, message: 'Registry cleared' });
        });
    }
};
