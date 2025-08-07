# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.1] - 2025-08-06

### Fixed
- Fixed critical issue with max retries not being enforced in RabbitMQ In node
- Corrected access to `x-delivery-count` header in nack function
- Improved debug logging for message processing and acknowledgment flow

### Changed
- Centralized retry enforcement logic in RabbitMQ In node
- Removed redundant maxRedeliveries property from Ack node
- Enhanced error handling and connection management

## [1.0.0] - 2025-08-06

### Added
- Initial release of RabbitMQ Connector for Node-RED
- RabbitMQ In node with manual acknowledgment support
- RabbitMQ Out node for publishing messages
- RabbitMQ Control node for queue management
- RabbitMQ Ack node for manual message acknowledgment
- Support for max retries and dead letter queue handling
- Comprehensive debug logging
