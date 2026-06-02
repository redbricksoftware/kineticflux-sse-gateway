/** DI injection tokens for the two ioredis connections (one subscribe-mode, one command-mode). */
export const SUBSCRIBER_REDIS = 'SUBSCRIBER_REDIS';
/** Separate Redis connection for INCR/DECR — a connection in subscribe mode cannot issue normal commands. */
export const COMMAND_REDIS = 'COMMAND_REDIS';
