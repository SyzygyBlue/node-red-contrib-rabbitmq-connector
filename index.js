'use strict';

/**
 * RabbitMQ Connector for Node-RED
 * 
 * A simplified RabbitMQ connector with essential features:
 * - Connection management
 * - Queue subscription with manual acknowledgment
 * - Message publishing to exchange+key or queue
 * - Basic queue control features
 */

module.exports = function(RED) {
    // This is the main entry point for the node-red-contrib-rabbitmq-connector module.
    // 
    // Node registration is handled in two ways:
    // 1. The 'nodes' property in package.json tells Node-RED to load each node file directly
    // 2. Each node file (config-node.js, in-node.js, etc.) registers itself with Node-RED
    // 
    // This file doesn't need to explicitly require and register nodes to avoid duplicate registration errors.
    // However, we can perform any module-level initialization here if needed in the future.
    
    // For now, this function is intentionally minimal.
};
