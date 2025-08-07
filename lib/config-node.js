'use strict';

/**
 * RabbitMQ Configuration Node
 * Manages the connection to RabbitMQ and provides channels for other nodes
 */

const amqplib = require('amqplib');

module.exports = function(RED) {
    class RabbitMQConfigNode {
        constructor(config) {
            RED.nodes.createNode(this, config);
            
            // Configuration properties
            this.name = config.name || 'RabbitMQ';
            this.host = config.host || 'localhost';
            this.port = config.port || 5672;
            this.vhost = config.vhost || '/';
            this.username = config.username || 'guest';
            this.password = config.password || 'guest';
            this.heartbeat = parseInt(config.heartbeat) || 60;
            this.connectionTimeout = parseInt(config.connectionTimeout) || 10000;
            this.reconnectTime = parseInt(config.reconnectTime) || 5000;
            
            // Connection state
            this.connection = null;
            this.channels = new Map(); // Map of channel names to channel instances
            this.connecting = false;
            this.reconnectTimer = null;
            this.status = { fill: 'red', shape: 'ring', text: 'disconnected' };
            
            // Connect to RabbitMQ
            this.connect();
            
            // Clean up on node removal
            this.on('close', (removed, done) => {
                this.cleanup();
                done();
            });
        }
        
        async connect() {
            if (this.connecting) return;
            
            this.connecting = true;
            const connectionUrl = `amqp://${encodeURIComponent(this.username)}:${encodeURIComponent(this.password)}@${this.host}:${this.port}${this.vhost}`;
            
            try {
                this.updateStatus('yellow', 'ring', 'connecting');
                
                // Connect to RabbitMQ
                this.connection = await amqplib.connect(connectionUrl, {
                    heartbeat: this.heartbeat,
                    timeout: this.connectionTimeout
                });
                
                // Set up connection event handlers
                this.connection.on('error', (err) => {
                    if (err.message !== 'Connection closing') {
                        this.logError('RabbitMQ connection error: ' + err.message);
                        this.scheduleReconnect();
                    }
                });
                
                this.connection.on('close', () => {
                    if (!this.closing) {
                        this.log('RabbitMQ connection closed unexpectedly');
                        this.scheduleReconnect();
                    }
                });
                
                this.updateStatus('green', 'dot', 'connected');
                this.log('Successfully connected to RabbitMQ');
                this.connecting = false;
                
                // Recreate any channels that were open before reconnection
                this.recreateChannels();
                
            } catch (err) {
                this.logError('Failed to connect to RabbitMQ: ' + err.message);
                this.connecting = false;
                this.scheduleReconnect();
            }
        }
        
        async getChannel(channelName = 'default') {
            if (!this.connection) {
                throw new Error('Not connected to RabbitMQ');
            }
            
            // Return existing channel if it exists
            if (this.channels.has(channelName)) {
                const channel = this.channels.get(channelName);
                if (channel) return channel;
            }
            
            // Create a new channel
            try {
                const channel = await this.connection.createChannel();
                this.channels.set(channelName, channel);
                
                // Set up channel error handling
                channel.on('error', (err) => {
                    this.logError(`Channel ${channelName} error: ${err.message}`);
                    this.channels.delete(channelName);
                });
                
                channel.on('close', () => {
                    this.channels.delete(channelName);
                });
                
                return channel;
                
            } catch (err) {
                this.logError(`Failed to create channel ${channelName}: ${err.message}`);
                throw err;
            }
        }
        
        async recreateChannels() {
            // This method would be called after reconnection to recreate any channels
            // that were open before the connection was lost
            // Implementation depends on specific requirements
        }
        
        scheduleReconnect() {
            if (this.reconnectTimer) {
                clearTimeout(this.reconnectTimer);
            }
            
            this.updateStatus('yellow', 'ring', `reconnecting in ${this.reconnectTime/1000}s`);
            
            this.reconnectTimer = setTimeout(() => {
                this.connect();
            }, this.reconnectTime);
        }
        
        cleanup() {
            this.closing = true;
            
            if (this.reconnectTimer) {
                clearTimeout(this.reconnectTimer);
                this.reconnectTimer = null;
            }
            
            // Close all channels
            for (const [name, channel] of this.channels) {
                try {
                    channel.close().catch(() => {});
                } catch (err) {
                    // Ignore errors during cleanup
                }
            }
            this.channels.clear();
            
            // Close the connection
            if (this.connection) {
                try {
                    this.connection.close().catch(() => {});
                } catch (err) {
                    // Ignore errors during cleanup
                }
                this.connection = null;
            }
            
            this.updateStatus('red', 'ring', 'disconnected');
        }
        
        updateStatus(fill, shape, text) {
            this.status = { fill, shape, text };
            this.emit('status', this.status);
        }
        
        logError(msg) {
            this.error(msg);
        }
        
        log(msg) {
            this.debug(msg);
        }
    }
    
    // Register the configuration node with Node-RED
    RED.nodes.registerType('rabbitmq-config', RabbitMQConfigNode, {
        credentials: {
            username: { type: 'text' },
            password: { type: 'password' }
        }
    });
};
