export const REDIS_CLIENT = 'REDIS_CLIENT';
export const REDIS_SUBSCRIBER_CLIENT = 'REDIS_SUBSCRIBER_CLIENT';

// Stream + group constants — must match what the Go bot publishes to
export const STREAM_KEY_PREFIX = 'transcriptions:';
export const CONSUMER_GROUP = 'nestjs-cg';
export const PUBSUB_CHANNEL_PREFIX = 'transcript:live:';
export const GRAPHQL_PUBSUB_TRIGGER = 'TRANSCRIPT_ADDED';