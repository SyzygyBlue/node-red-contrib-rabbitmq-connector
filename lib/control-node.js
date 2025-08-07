'use strict';

/**
 * RabbitMQ Control Node
 * Provides control operations for RabbitMQ queues
 */

module.exports = function(RED) {
    class RabbitMQControlNode {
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
            this.name = config.name || 'RabbitMQ Control';
            this.operation = config.operation || 'getStatus';
            this.queue = config.queue || '';
            this.targetNodeId = config.targetNodeId || '';
            
            // Set up status
            this.updateStatus('blue', 'ring', 'ready');
            
            // Handle incoming messages
            this.on('input', (msg, send, done) => {
                this.onInput(msg, send, done);
            });
            
            // Handle node close
            this.on('close', (done) => {
                this.cleanup(done);
            });
        }
        
        async onInput(msg, send, done) {
            try {
                // Determine the operation from msg.operation or node configuration
                const operation = msg.operation || this.operation;
                
                // Determine the target queue from msg.queue, node configuration, or msg.topic
                let queue = msg.queue || this.queue || '';
                
                // If targetNodeId is provided, find the target node to get its queue
                if (this.targetNodeId) {
                    const targetNode = RED.nodes.getNode(this.targetNodeId);
                    if (targetNode && typeof targetNode.getQueueName === 'function') {
                        queue = targetNode.getQueueName();
                    }
                }
                
                if (!queue && operation !== 'listQueues') {
                    throw new Error('No queue specified');
                }
                
                let result;
                
                // Execute the requested operation
                switch (operation.toLowerCase()) {
                    case 'pause':
                        result = await this.pauseQueue(queue);
                        break;
                        
                    case 'resume':
                        result = await this.resumeQueue(queue);
                        break;
                        
                    case 'getstatus':
                        result = await this.getQueueStatus(queue);
                        break;
                        
                    case 'purge':
                        result = await this.purgeQueue(queue);
                        break;
                        
                    case 'listqueues':
                        result = await this.listQueues();
                        break;
                        
                    case 'getdlqstatus':
                        result = await this.getDeadLetterQueueStatus(queue);
                        break;
                        
                    case 'purgedlq':
                        result = await this.purgeDeadLetterQueue(queue);
                        break;
                        
                    case 'replaydlq':
                        result = await this.replayDeadLetterQueue(queue, msg.count);
                        break;
                        
                    default:
                        throw new Error(`Unsupported operation: ${operation}`);
                }
                
                // Prepare the output message
                const outputMsg = {
                    ...msg,
                    payload: result,
                    topic: queue,
                    operation: operation.toLowerCase(),
                    success: true
                };
                
                // Send the result
                send([outputMsg, null]);
                
                // Update status to show the last operation
                this.updateStatus('blue', 'dot', `${operation} completed`);
                
                // Reset status after a short delay
                if (this.statusTimer) clearTimeout(this.statusTimer);
                this.statusTimer = setTimeout(() => {
                    this.updateStatus('blue', 'ring', 'ready');
                }, 2000);
                
                if (done) done();
                
            } catch (err) {
                this.error(`Control operation failed: ${err.message}`);
                
                // Send error output
                const errorMsg = {
                    ...msg,
                    payload: {
                        error: err.message,
                        operation: this.operation,
                        success: false
                    }
                };
                
                send([null, errorMsg]);
                
                // Update status to show error
                this.updateStatus('red', 'ring', 'error');
                
                if (done) done();
            }
        }
        
        async pauseQueue(queue) {
            const nodes = this.findQueueNodes(queue);
            if (nodes.length === 0) {
                throw new Error(`No active consumers found for queue: ${queue}`);
            }
            
            let paused = 0;
            for (const node of nodes) {
                if (typeof node.pause === 'function') {
                    if (node.pause()) paused++;
                }
            }
            
            return {
                queue,
                action: 'pause',
                paused,
                totalConsumers: nodes.length,
                success: paused > 0,
                message: paused > 0 
                    ? `Paused ${paused} consumer(s) for queue: ${queue}`
                    : 'No consumers were paused'
            };
        }
        
        async resumeQueue(queue) {
            const nodes = this.findQueueNodes(queue);
            if (nodes.length === 0) {
                throw new Error(`No paused consumers found for queue: ${queue}`);
            }
            
            let resumed = 0;
            for (const node of nodes) {
                if (typeof node.resume === 'function') {
                    if (node.resume()) resumed++;
                }
            }
            
            return {
                queue,
                action: 'resume',
                resumed,
                totalConsumers: nodes.length,
                success: resumed > 0,
                message: resumed > 0 
                    ? `Resumed ${resumed} consumer(s) for queue: ${queue}`
                    : 'No consumers were resumed'
            };
        }
        
        async getQueueStatus(queue) {
            const nodes = this.findQueueNodes(queue);
            const channel = await this.server.getChannel(`control-${this.id}`);
            
            try {
                // Get queue info from RabbitMQ
                const queueInfo = await channel.checkQueue(queue);
                
                // Get consumer info from our nodes
                const consumers = [];
                for (const node of nodes) {
                    if (typeof node.getQueueStatus === 'function') {
                        consumers.push(node.getQueueStatus());
                    }
                }
                
                return {
                    queue,
                    action: 'getStatus',
                    success: true,
                    ...queueInfo,
                    consumers,
                    consumerCount: consumers.length
                };
                
            } catch (err) {
                // If the queue doesn't exist but we have consumers, it might be a dynamic queue
                if (nodes.length > 0) {
                    const consumerStatus = nodes.map(node => 
                        typeof node.getQueueStatus === 'function' ? node.getQueueStatus() : null
                    ).filter(Boolean);
                    
                    return {
                        queue,
                        action: 'getStatus',
                        success: true,
                        message: 'Queue not found on broker, but has active consumers',
                        consumerCount: consumerStatus.length,
                        consumers: consumerStatus,
                        queueNotFound: true
                    };
                }
                
                throw err;
            }
        }
        
        async purgeQueue(queue) {
            const channel = await this.server.getChannel(`control-${this.id}`);
            const result = await channel.purgeQueue(queue);
            
            return {
                queue,
                action: 'purge',
                success: true,
                message: `Purged ${result.messageCount} messages from queue: ${queue}`,
                ...result
            };
        }
        
        async listQueues() {
            const channel = await this.server.getChannel(`control-${this.id}`);
            
            // This requires the management plugin or a custom implementation
            // For simplicity, we'll return an empty array with a message
            // In a real implementation, you would use the management API
            
            return {
                action: 'listQueues',
                success: true,
                message: 'List queues requires RabbitMQ Management API integration',
                queues: []
            };
        }
        
        async getDeadLetterQueueStatus(queue) {
            const dlqName = this.getDeadLetterQueueName(queue);
            const channel = await this.server.getChannel(`control-${this.id}`);
            
            try {
                const queueInfo = await channel.checkQueue(dlqName);
                
                return {
                    queue,
                    deadLetterQueue: dlqName,
                    action: 'getDlqStatus',
                    success: true,
                    ...queueInfo
                };
                
            } catch (err) {
                // If the DLQ doesn't exist, return an empty result
                if (err.code === 404) {
                    return {
                        queue,
                        deadLetterQueue: dlqName,
                        action: 'getDlqStatus',
                        success: true,
                        message: 'Dead letter queue not found',
                        messageCount: 0,
                        consumerCount: 0
                    };
                }
                
                throw err;
            }
        }
        
        async purgeDeadLetterQueue(queue) {
            const dlqName = this.getDeadLetterQueueName(queue);
            const channel = await this.server.getChannel(`control-${this.id}`);
            
            try {
                const result = await channel.purgeQueue(dlqName);
                
                return {
                    queue,
                    deadLetterQueue: dlqName,
                    action: 'purgeDlq',
                    success: true,
                    message: `Purged ${result.messageCount} messages from dead letter queue: ${dlqName}`,
                    ...result
                };
                
            } catch (err) {
                if (err.code === 404) {
                    return {
                        queue,
                        deadLetterQueue: dlqName,
                        action: 'purgeDlq',
                        success: true,
                        message: 'Dead letter queue not found',
                        messageCount: 0
                    };
                }
                
                throw err;
            }
        }
        
        async replayDeadLetterQueue(queue, count = 10) {
            const dlqName = this.getDeadLetterQueueName(queue);
            const channel = await this.server.getChannel(`control-${this.id}`);
            
            try {
                // Get messages from DLQ
                const messages = [];
                let messageCount = 0;
                
                // Use a consumer to get messages from DLQ
                await channel.consume(dlqName, (msg) => {
                    if (!msg) return; // Consumer cancelled
                    
                    messageCount++;
                    
                    // Publish the message back to the original queue
                    channel.publish(
                        '', // Default exchange
                        queue,
                        msg.content,
                        {
                            ...msg.properties,
                            headers: {
                                ...(msg.properties.headers || {}),
                                'x-death': undefined, // Remove x-death header
                                'x-replayed': true,   // Add replayed flag
                                'x-replayed-from': dlqName,
                                'x-replayed-at': new Date().toISOString()
                            }
                        }
                    );
                    
                    // Acknowledge the message to remove it from DLQ
                    channel.ack(msg);
                    
                    // Store message info for the result
                    messages.push({
                        messageId: msg.properties.messageId,
                        originalRoutingKey: msg.fields.routingKey,
                        timestamp: msg.properties.timestamp,
                        replayedAt: new Date().toISOString()
                    });
                    
                    // Stop after reaching the requested count
                    if (messageCount >= count) {
                        channel.cancel(msg.fields.consumerTag);
                    }
                }, { noAck: false });
                
                return {
                    queue,
                    deadLetterQueue: dlqName,
                    action: 'replayDlq',
                    success: true,
                    message: `Replayed ${messageCount} messages from dead letter queue to ${queue}`,
                    replayedCount: messageCount,
                    messages
                };
                
            } catch (err) {
                if (err.code === 404) {
                    return {
                        queue,
                        deadLetterQueue: dlqName,
                        action: 'replayDlq',
                        success: false,
                        message: 'Dead letter queue not found',
                        replayedCount: 0
                    };
                }
                
                throw err;
            }
        }
        
        getDeadLetterQueueName(queue) {
            // Default DLQ naming convention: {original-queue}.dlq
            return `${queue}.dlq`;
        }
        
        findQueueNodes(queue) {
            const nodes = [];
            
            // Find all RabbitMQ In nodes that match the queue
            RED.nodes.eachNode((node) => {
                if (node.type === 'rabbitmq in' && 
                    (node.queue === queue || queue === '')) {
                    const nodeInstance = RED.nodes.getNode(node.id);
                    if (nodeInstance) {
                        nodes.push(nodeInstance);
                    }
                }
            });
            
            return nodes;
        }
        
        cleanup(done) {
            // Clean up any resources
            if (this.statusTimer) {
                clearTimeout(this.statusTimer);
                this.statusTimer = null;
            }
            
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
    RED.nodes.registerType('rabbitmq control', RabbitMQControlNode);
};
